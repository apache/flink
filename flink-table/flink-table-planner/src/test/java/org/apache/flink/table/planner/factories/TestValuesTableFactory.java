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

package org.apache.flink.table.planner.factories;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.io.OutputFormat;
import org.apache.flink.api.common.serialization.SerializerConfigImpl;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.source.DynamicFilteringValuesSource;
import org.apache.flink.connector.source.TerminatingLogic;
import org.apache.flink.connector.source.ValuesSource;
import org.apache.flink.legacy.table.connector.source.SourceFunctionProvider;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSink;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.legacy.SinkFunction;
import org.apache.flink.streaming.api.functions.source.legacy.FromElementsFunction;
import org.apache.flink.streaming.api.functions.source.legacy.SourceFunction;
import org.apache.flink.streaming.api.legacy.io.CollectionInputFormat;
import org.apache.flink.table.api.TableException;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.TableDistribution;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.ProviderContext;
import org.apache.flink.table.connector.RuntimeConverter;
import org.apache.flink.table.connector.sink.DataStreamSinkProvider;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.sink.OutputFormatProvider;
import org.apache.flink.table.connector.sink.abilities.SupportsBucketing;
import org.apache.flink.table.connector.sink.abilities.SupportsOverwrite;
import org.apache.flink.table.connector.sink.abilities.SupportsPartitioning;
import org.apache.flink.table.connector.sink.abilities.SupportsTargetColumnWriting;
import org.apache.flink.table.connector.sink.abilities.SupportsWritingMetadata;
import org.apache.flink.table.connector.sink.legacy.SinkFunctionProvider;
import org.apache.flink.table.connector.source.DataStreamScanProvider;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.InputFormatProvider;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.connector.source.VectorSearchTableSource;
import org.apache.flink.table.connector.source.abilities.SupportsAggregatePushDown;
import org.apache.flink.table.connector.source.abilities.SupportsDynamicFiltering;
import org.apache.flink.table.connector.source.abilities.SupportsFilterPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsLimitPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsLookupCustomShuffle;
import org.apache.flink.table.connector.source.abilities.SupportsPartitionPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsProjectionPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsReadingMetadata;
import org.apache.flink.table.connector.source.abilities.SupportsSourceWatermark;
import org.apache.flink.table.connector.source.abilities.SupportsWatermarkPushDown;
import org.apache.flink.table.connector.source.lookup.AsyncLookupFunctionProvider;
import org.apache.flink.table.connector.source.lookup.FullCachingLookupProvider;
import org.apache.flink.table.connector.source.lookup.LookupFunctionProvider;
import org.apache.flink.table.connector.source.lookup.LookupOptions;
import org.apache.flink.table.connector.source.lookup.PartialCachingAsyncLookupProvider;
import org.apache.flink.table.connector.source.lookup.PartialCachingLookupProvider;
import org.apache.flink.table.connector.source.lookup.cache.DefaultLookupCache;
import org.apache.flink.table.connector.source.lookup.cache.LookupCache;
import org.apache.flink.table.connector.source.lookup.cache.trigger.CacheReloadTrigger;
import org.apache.flink.table.connector.source.lookup.cache.trigger.PeriodicCacheReloadTrigger;
import org.apache.flink.table.connector.source.search.AsyncVectorSearchFunctionProvider;
import org.apache.flink.table.connector.source.search.VectorSearchFunctionProvider;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.util.DataFormatConverters;
import org.apache.flink.table.expressions.AggregateExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.functions.AsyncLookupFunction;
import org.apache.flink.table.functions.AsyncTableFunction;
import org.apache.flink.table.functions.AsyncVectorSearchFunction;
import org.apache.flink.table.functions.FunctionDefinition;
import org.apache.flink.table.functions.LookupFunction;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.table.functions.VectorSearchFunction;
import org.apache.flink.table.legacy.api.TableSchema;
import org.apache.flink.table.legacy.api.WatermarkSpec;
import org.apache.flink.table.legacy.connector.source.AsyncTableFunctionProvider;
import org.apache.flink.table.legacy.connector.source.TableFunctionProvider;
import org.apache.flink.table.planner.codegen.CodeGeneratorContext;
import org.apache.flink.table.planner.codegen.ProjectionCodeGenerator;
import org.apache.flink.table.planner.factories.TestValuesRuntimeFunctions.AppendingOutputFormat;
import org.apache.flink.table.planner.factories.TestValuesRuntimeFunctions.AppendingSinkFunction;
import org.apache.flink.table.planner.factories.TestValuesRuntimeFunctions.AsyncTestValueLookupFunction;
import org.apache.flink.table.planner.factories.TestValuesRuntimeFunctions.KeyedUpsertingSinkFunction;
import org.apache.flink.table.planner.factories.TestValuesRuntimeFunctions.RetractingSinkFunction;
import org.apache.flink.table.planner.factories.TestValuesRuntimeFunctions.TestNoLookupUntilNthAccessAsyncLookupFunction;
import org.apache.flink.table.planner.factories.TestValuesRuntimeFunctions.TestNoLookupUntilNthAccessLookupFunction;
import org.apache.flink.table.planner.factories.TestValuesRuntimeFunctions.TestValuesLookupFunction;
import org.apache.flink.table.planner.functions.aggfunctions.Count1AggFunction;
import org.apache.flink.table.planner.functions.aggfunctions.CountAggFunction;
import org.apache.flink.table.planner.functions.aggfunctions.MaxAggFunction;
import org.apache.flink.table.planner.functions.aggfunctions.MinAggFunction;
import org.apache.flink.table.planner.functions.aggfunctions.Sum0AggFunction;
import org.apache.flink.table.planner.functions.aggfunctions.SumAggFunction;
import org.apache.flink.table.planner.runtime.utils.FailingCollectionSource;
import org.apache.flink.table.planner.utils.FilterUtils;
import org.apache.flink.table.planner.utils.JavaScalaConversionUtil;
import org.apache.flink.table.runtime.functions.table.fullcache.inputformat.FullCacheTestInputFormat;
import org.apache.flink.table.runtime.generated.GeneratedProjection;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.utils.LogicalTypeParser;
import org.apache.flink.table.types.utils.DataTypeUtils;
import org.apache.flink.table.types.utils.TypeConversions;
import org.apache.flink.table.utils.TableSchemaUtils;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.InstantiationUtil;
import org.apache.flink.util.Preconditions;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.stream.Collectors;

import scala.collection.Seq;

import static org.apache.flink.table.connector.source.lookup.LookupOptions.CACHE_TYPE;
import static org.apache.flink.table.connector.source.lookup.LookupOptions.FULL_CACHE_PERIODIC_RELOAD_INTERVAL;
import static org.apache.flink.table.connector.source.lookup.LookupOptions.FULL_CACHE_PERIODIC_RELOAD_SCHEDULE_MODE;
import static org.apache.flink.table.connector.source.lookup.LookupOptions.FULL_CACHE_RELOAD_STRATEGY;
import static org.apache.flink.table.connector.source.lookup.LookupOptions.FULL_CACHE_TIMED_RELOAD_INTERVAL_IN_DAYS;
import static org.apache.flink.table.connector.source.lookup.LookupOptions.FULL_CACHE_TIMED_RELOAD_ISO_TIME;
import static org.apache.flink.table.connector.source.lookup.LookupOptions.PARTIAL_CACHE_CACHE_MISSING_KEY;
import static org.apache.flink.table.connector.source.lookup.LookupOptions.PARTIAL_CACHE_EXPIRE_AFTER_ACCESS;
import static org.apache.flink.table.connector.source.lookup.LookupOptions.PARTIAL_CACHE_EXPIRE_AFTER_WRITE;
import static org.apache.flink.table.connector.source.lookup.LookupOptions.PARTIAL_CACHE_MAX_ROWS;
import static org.apache.flink.util.Preconditions.checkArgument;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Test implementation of {@link DynamicTableSourceFactory} that creates a source that produces a
 * sequence of values. And {@link TestValuesScanTableSource} can push down filter into table source.
 * And it has some limitations. A predicate can be pushed down only if it satisfies the following
 * conditions: 1. field name is in filterable-fields, which are defined in with properties. 2. the
 * field type all should be comparable. 3. UDF is UPPER or LOWER.
 */
public final class TestValuesTableFactory
        implements DynamicTableSourceFactory, DynamicTableSinkFactory {

    // --------------------------------------------------------------------------------------------
    // Data Registration
    // --------------------------------------------------------------------------------------------

    private static final AtomicInteger idCounter = new AtomicInteger(0);
    private static final Map<String, Collection<Row>> registeredData = new HashMap<>();
    private static final Map<String, Collection<RowData>> registeredRowData = new HashMap<>();
    // The difference between registeredConsumedData and `registeredData` is that
    // `registeredData` is used for data delivered from the source to downstream, while the rows in
    // `registeredConsumedData` will not be sent to downstream and are only used for lookup.
    private static final Map<String, Collection<Row>> registeredConsumedData = new HashMap<>();

    /**
     * Register the given data into the data factory context and return the data id. The data id can
     * be used as a reference to the registered data in data connector DDL.
     */
    public static String registerData(Collection<Row> data) {
        String id = String.valueOf(idCounter.incrementAndGet());
        registeredData.put(id, data);
        return id;
    }

    /**
     * Register the given data into the data factory context and return the data id. The data id can
     * be used as a reference to the registered data in data connector DDL.
     */
    public static String registerData(Seq<Row> data) {
        return registerData(JavaScalaConversionUtil.toJava(data));
    }

    /**
     * Register the given internal RowData into the data factory context and return the data id. The
     * data id can be used as a reference to the registered data in data connector DDL.
     */
    public static String registerRowData(Collection<RowData> data) {
        String id = String.valueOf(idCounter.incrementAndGet());
        registeredRowData.put(id, data);
        return id;
    }

    /**
     * Register the given internal RowData into the data factory context and return the data id. The
     * data id can be used as a reference to the registered data in data connector DDL.
     */
    public static String registerRowData(Seq<RowData> data) {
        return registerRowData(JavaScalaConversionUtil.toJava(data));
    }

    /**
     * Register the given data into the data factory context with the specified id. The data id can
     * be generated by {@link #registerData}.
     *
     * <p>Different with {@link #registerData}, the consumed data registered by this function will
     * not be re-consumed by the source to be sent to downstream operators.
     */
    public static void registerConsumedData(Collection<Row> data, String id) {
        if (registeredConsumedData.containsKey(id)) {
            throw new IllegalArgumentException("Consumed data already exists");
        }
        registeredConsumedData.put(id, data);
    }

    /**
     * Returns received raw results of the registered table sink. The raw results are encoded with
     * {@link RowKind}.
     *
     * @param tableName the table name of the registered table sink.
     */
    public static List<String> getRawResultsAsStrings(String tableName) {
        return TestValuesRuntimeFunctions.getRawResultsAsStrings(tableName);
    }

    /**
     * Returns received raw results of the registered table sink.
     *
     * @param tableName the table name of the registered table sink.
     */
    public static List<Row> getRawResults(String tableName) {
        return TestValuesRuntimeFunctions.getRawResults(tableName);
    }

    /**
     * Returns received row results if there has been exactly one sink, and throws an error
     * otherwise.
     *
     * <p>The raw results are encoded with {@link RowKind}.
     */
    public static List<String> getOnlyRawResultsAsStrings() {
        return TestValuesRuntimeFunctions.getOnlyRawResultsAsStrings();
    }

    /**
     * Returns materialized (final) results of the registered table sink.
     *
     * @param tableName the table name of the registered table sink.
     */
    public static List<String> getResultsAsStrings(String tableName) {
        return TestValuesRuntimeFunctions.getResultsAsStrings(tableName);
    }

    /**
     * Returns materialized (final) results of the registered table sink.
     *
     * @param tableName the table name of the registered table sink.
     */
    public static List<Row> getResults(String tableName) {
        return TestValuesRuntimeFunctions.getResults(tableName);
    }

    /**
     * Registers an observer for a table that gets notified of each incoming raw data for every
     * subtask. It gets all rows seen so far, by a given task.
     *
     * @param tableName the table name of the registered table sink.
     * @param observer the observer to be notified
     */
    public static void registerLocalRawResultsObserver(
            String tableName, BiConsumer<Integer, List<Row>> observer) {
        TestValuesRuntimeFunctions.registerLocalRawResultsObserver(tableName, observer);
    }

    /**
     * Returns a future that completes once source {@code tableName} has emitted at least {@code
     * targetCount} rows (cumulative across all subtasks). Useful for triggering a savepoint at a
     * controlled point when the operator under test produces no output yet. For now only wired for
     * the watermark-push-down {@code NewSource} runtime used by restore tests.
     */
    public static CompletableFuture<Void> awaitSourceEmitted(String tableName, int targetCount) {
        return TestValuesRuntimeFunctions.awaitSourceEmitted(tableName, targetCount);
    }

    public static List<Watermark> getWatermarkOutput(String tableName) {
        return TestValuesRuntimeFunctions.getWatermarks(tableName);
    }

    /** Removes the registered data under the given data id. */
    public static void clearAllData() {
        registeredData.clear();
        registeredRowData.clear();
        registeredConsumedData.clear();
        TestValuesRuntimeFunctions.clearResults();
    }

    /** Creates a changelog row from the given RowKind short string and value objects. */
    public static Row changelogRow(String rowKind, Object... values) {
        RowKind kind = parseRowKind(rowKind);
        return Row.ofKind(kind, values);
    }

    /** Parse the given RowKind short string into instance of RowKind. */
    private static RowKind parseRowKind(String rowKindShortString) {
        switch (rowKindShortString) {
            case "+I":
                return RowKind.INSERT;
            case "-U":
                return RowKind.UPDATE_BEFORE;
            case "+U":
                return RowKind.UPDATE_AFTER;
            case "-D":
                return RowKind.DELETE;
            default:
                throw new IllegalArgumentException(
                        "Unsupported RowKind string: " + rowKindShortString);
        }
    }

    // --------------------------------------------------------------------------------------------
    // Factory
    // --------------------------------------------------------------------------------------------

    public static final AtomicInteger RESOURCE_COUNTER = new AtomicInteger();

    public static final String IDENTIFIER = "values";

    private static final ConfigOption<String> DATA_ID =
            ConfigOptions.key("data-id").stringType().noDefaultValue();

    private static final ConfigOption<Boolean> BOUNDED =
            ConfigOptions.key("bounded").booleanType().defaultValue(false);

    private static final ConfigOption<Boolean> TERMINATING =
            ConfigOptions.key("terminating")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Declares the behaviour of sources after all data has been"
                                    + " produced. It is separate from 'bounded', because even if a source"
                                    + " is unbounded it can stop producing records and shutdown.");

    private static final ConfigOption<String> CHANGELOG_MODE =
            ConfigOptions.key("changelog-mode")
                    .stringType()
                    .defaultValue("I"); // all available "I,UA,UB,D"

    private static final ConfigOption<String> RUNTIME_SOURCE =
            ConfigOptions.key("runtime-source")
                    .stringType()
                    .defaultValue("SourceFunction")
                    .withDescription(
                            "Accepted values are: SourceFunction, InputFormat, DataStream, NewSource");

    private static final ConfigOption<Boolean> FAILING_SOURCE =
            ConfigOptions.key("failing-source").booleanType().defaultValue(false);

    private static final ConfigOption<String> RUNTIME_SINK =
            ConfigOptions.key("runtime-sink")
                    .stringType()
                    .defaultValue("SinkFunction"); // another is "OutputFormat"

    private static final ConfigOption<String> TABLE_SOURCE_CLASS =
            ConfigOptions.key("table-source-class")
                    .stringType()
                    .defaultValue("DEFAULT"); // class path which implements DynamicTableSource

    private static final ConfigOption<String> TABLE_SINK_CLASS =
            ConfigOptions.key("table-sink-class")
                    .stringType()
                    .defaultValue("DEFAULT"); // class path which implements DynamicTableSink

    private static final ConfigOption<String> LOOKUP_FUNCTION_CLASS =
            ConfigOptions.key("lookup-function-class").stringType().noDefaultValue();

    private static final ConfigOption<Integer> LOOKUP_THRESHOLD =
            ConfigOptions.key("start-lookup-threshold")
                    .intType()
                    .defaultValue(-1)
                    .withDescription(
                            "The threshold which backend lookup function will not do real lookup for"
                                    + " a key (returns null value immediately) until its lookup times beyond");
    private static final ConfigOption<Boolean> ASYNC_ENABLED =
            ConfigOptions.key("async").booleanType().defaultValue(false);

    private static final ConfigOption<Boolean> DISABLE_LOOKUP =
            ConfigOptions.key("disable-lookup").booleanType().defaultValue(false);

    private static final ConfigOption<Boolean> ENABLE_VECTOR_SEARCH =
            ConfigOptions.key("enable-vector-search").booleanType().defaultValue(false);

    private static final ConfigOption<Boolean> SINK_INSERT_ONLY =
            ConfigOptions.key("sink-insert-only").booleanType().defaultValue(true);

    private static final ConfigOption<Integer> SINK_EXPECTED_MESSAGES_NUM =
            ConfigOptions.key("sink-expected-messages-num").intType().defaultValue(-1);

    private static final ConfigOption<Boolean> ENABLE_PROJECTION_PUSH_DOWN =
            ConfigOptions.key("enable-projection-push-down").booleanType().defaultValue(true);

    private static final ConfigOption<Boolean> ENABLE_AGGREGATE_PUSH_DOWN =
            ConfigOptions.key("enable-aggregate-push-down").booleanType().defaultValue(true);

    private static final ConfigOption<Boolean> NESTED_PROJECTION_SUPPORTED =
            ConfigOptions.key("nested-projection-supported").booleanType().defaultValue(false);

    private static final ConfigOption<List<String>> FILTERABLE_FIELDS =
            ConfigOptions.key("filterable-fields").stringType().asList().noDefaultValue();

    private static final ConfigOption<List<String>> DYNAMIC_FILTERING_FIELDS =
            ConfigOptions.key("dynamic-filtering-fields").stringType().asList().noDefaultValue();

    private static final ConfigOption<Boolean> ENABLE_WATERMARK_PUSH_DOWN =
            ConfigOptions.key("enable-watermark-push-down").booleanType().defaultValue(false);

    private static final ConfigOption<Boolean> ENABLE_METADATA_FILTER_PUSH_DOWN =
            ConfigOptions.key("enable-metadata-filter-push-down").booleanType().defaultValue(false);

    private static final ConfigOption<Boolean> ENABLE_CUSTOM_SHUFFLE =
            ConfigOptions.key("enable-custom-shuffle").booleanType().defaultValue(false);

    private static final ConfigOption<Boolean> CUSTOM_SHUFFLE_DETERMINISTIC =
            ConfigOptions.key("custom-shuffle-deterministic").booleanType().defaultValue(true);

    private static final ConfigOption<Boolean> CUSTOM_SHUFFLE_EMPTY_PARTITIONER =
            ConfigOptions.key("custom-shuffle-empty-partitioner").booleanType().defaultValue(false);

    private static final ConfigOption<Boolean> INTERNAL_DATA =
            ConfigOptions.key("register-internal-data")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "The registered data is internal type data, "
                                    + "which can be collected by the source directly.");

    private static final ConfigOption<Map<String, String>> READABLE_METADATA =
            ConfigOptions.key("readable-metadata")
                    .mapType()
                    .defaultValue(Collections.emptyMap())
                    .withDescription(
                            "Optional map of 'metadata_key:data_type,...'. The order will be alphabetically. "
                                    + "The metadata is part of the data when enabled.");

    private static final ConfigOption<Map<String, String>> WRITABLE_METADATA =
            ConfigOptions.key("writable-metadata")
                    .mapType()
                    .defaultValue(Collections.emptyMap())
                    .withDescription(
                            "Optional map of 'metadata_key:data_type'. The order will be alphabetically. "
                                    + "The metadata is part of the data when enabled.");

    private static final ConfigOption<Boolean> SINK_DROP_LATE_EVENT =
            ConfigOptions.key("sink.drop-late-event")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Option to determine whether to discard the late event.");

    private static final ConfigOption<Boolean> SINK_BUCKET_COUNT_REQUIRED =
            ConfigOptions.key("sink.bucket-count-required")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Option to determine whether or not to require the distribution bucket count");

    private static final ConfigOption<Boolean> SINK_SUPPORTS_DELETE_BY_KEY =
            ConfigOptions.key("sink.supports-delete-by-key")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Option to determine whether or not to require deletes to have the"
                                    + " entire row or is a delete by key sufficient.");

    private static final ConfigOption<Boolean> SOURCE_PRODUCES_DELETE_BY_KEY =
            ConfigOptions.key("source.produces-delete-by-key")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Option to determine whether or not to require deletes to have the"
                                    + " entire row or is a delete by key sufficient.");

    private static final ConfigOption<Integer> SOURCE_NUM_ELEMENT_TO_SKIP =
            ConfigOptions.key("source.num-element-to-skip")
                    .intType()
                    .defaultValue(-1)
                    .withDescription("Option to define the number of elements to skip.");

    private static final ConfigOption<Integer> SOURCE_SLEEP_AFTER_ELEMENTS =
            ConfigOptions.key("source.sleep-after-elements")
                    .intType()
                    .defaultValue(-1)
                    .withDescription(
                            "Option to specify the number of elements to process before sleeping for a specific amount of time. "
                                    + "The default value is -1, which means that this process is skipped.");

    private static final ConfigOption<Duration> SOURCE_SLEEP_TIME =
            ConfigOptions.key("source.sleep-time")
                    .durationType()
                    .defaultValue(Duration.ofMillis(0))
                    .withDescription(
                            "Option to specify the amount of time to sleep after processing every N elements. "
                                    + "The default value is 0, which means that no sleep is performed");

    public static final ConfigOption<Integer> LATENCY =
            ConfigOptions.key("latency")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "Latency in milliseconds for async vector search call for each row. "
                                    + "If not set, the default is random between 0ms and 1000ms.");

    /**
     * Parse partition list from Options with the format as
     * "key1:val1,key2:val2;key1:val3,key2:val4".
     */
    private static final ConfigOption<List<String>> PARTITION_LIST =
            ConfigOptions.key("partition-list").stringType().asList().defaultValues();

    private static final ConfigOption<String> SINK_CHANGELOG_MODE_ENFORCED =
            ConfigOptions.key("sink-changelog-mode-enforced").stringType().noDefaultValue();

    private static final ConfigOption<Integer> SOURCE_PARALLELISM = FactoryUtil.SOURCE_PARALLELISM;

    private static final ConfigOption<Integer> SINK_PARALLELISM = FactoryUtil.SINK_PARALLELISM;

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public DynamicTableSource createDynamicTableSource(Context context) {
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);

        helper.validate();

        ChangelogMode changelogMode =
                parseChangelogMode(
                        helper.getOptions().get(CHANGELOG_MODE),
                        helper.getOptions().get(SOURCE_PRODUCES_DELETE_BY_KEY));
        String runtimeSource = helper.getOptions().get(RUNTIME_SOURCE);
        boolean isBounded = helper.getOptions().get(BOUNDED);
        boolean isFinite = helper.getOptions().get(TERMINATING);
        String dataId = helper.getOptions().get(DATA_ID);
        String sourceClass = helper.getOptions().get(TABLE_SOURCE_CLASS);
        boolean isAsync = helper.getOptions().get(ASYNC_ENABLED);
        String lookupFunctionClass = helper.getOptions().get(LOOKUP_FUNCTION_CLASS);
        boolean disableLookup = helper.getOptions().get(DISABLE_LOOKUP);
        boolean enableVectorSearch = helper.getOptions().get(ENABLE_VECTOR_SEARCH);
        boolean enableProjectionPushDown = helper.getOptions().get(ENABLE_PROJECTION_PUSH_DOWN);
        boolean enableAggregatePushDown = helper.getOptions().get(ENABLE_AGGREGATE_PUSH_DOWN);
        boolean nestedProjectionSupported = helper.getOptions().get(NESTED_PROJECTION_SUPPORTED);
        boolean enableWatermarkPushDown = helper.getOptions().get(ENABLE_WATERMARK_PUSH_DOWN);
        boolean enableMetadataFilterPushDown =
                helper.getOptions().get(ENABLE_METADATA_FILTER_PUSH_DOWN);
        boolean failingSource = helper.getOptions().get(FAILING_SOURCE);
        int numElementToSkip = helper.getOptions().get(SOURCE_NUM_ELEMENT_TO_SKIP);
        boolean internalData = helper.getOptions().get(INTERNAL_DATA);
        int lookupThreshold = helper.getOptions().get(LOOKUP_THRESHOLD);
        int sleepAfterElements = helper.getOptions().get(SOURCE_SLEEP_AFTER_ELEMENTS);
        long sleepTimeMillis = helper.getOptions().get(SOURCE_SLEEP_TIME).toMillis();
        boolean enableCustomShuffle = helper.getOptions().get(ENABLE_CUSTOM_SHUFFLE);
        boolean customShuffleIsDeterministic =
                helper.getOptions().get(CUSTOM_SHUFFLE_DETERMINISTIC);
        boolean customShuffleEmptyPartitioner =
                helper.getOptions().get(CUSTOM_SHUFFLE_EMPTY_PARTITIONER);
        Integer parallelism = helper.getOptions().get(SOURCE_PARALLELISM);
        DefaultLookupCache cache = null;
        if (helper.getOptions().get(CACHE_TYPE).equals(LookupOptions.LookupCacheType.PARTIAL)) {
            cache = DefaultLookupCache.fromConfig(helper.getOptions());
        }
        CacheReloadTrigger reloadTrigger = null;
        if (helper.getOptions().get(CACHE_TYPE).equals(LookupOptions.LookupCacheType.FULL)) {
            reloadTrigger = PeriodicCacheReloadTrigger.fromConfig(helper.getOptions());
        }

        Optional<List<String>> filterableFields =
                helper.getOptions().getOptional(FILTERABLE_FIELDS);
        Set<String> filterableFieldsSet = new HashSet<>();
        filterableFields.ifPresent(filterableFieldsSet::addAll);

        // Dynamic filtering fields using for tests
        Optional<List<String>> dynamicFilteringFields =
                helper.getOptions().getOptional(DYNAMIC_FILTERING_FIELDS);
        Set<String> dynamicFilteringFieldsSet = new HashSet<>();
        dynamicFilteringFields.ifPresent(dynamicFilteringFieldsSet::addAll);

        final Map<String, DataType> readableMetadata =
                convertToMetadataMap(
                        helper.getOptions().get(READABLE_METADATA), context.getClassLoader());

        if (!isFinite && isBounded) {
            throw new IllegalArgumentException(
                    "Source can not be bounded and infinite at the same time.");
        }

        TerminatingLogic terminating =
                isFinite ? TerminatingLogic.FINITE : TerminatingLogic.INFINITE;
        Boundedness boundedness =
                isBounded ? Boundedness.BOUNDED : Boundedness.CONTINUOUS_UNBOUNDED;

        if (sourceClass.equals("DEFAULT")) {
            if (internalData) {
                return new TestValuesScanTableSourceWithInternalData(
                        dataId, isBounded, sleepAfterElements, sleepTimeMillis);
            }

            Collection<Row> data = registeredData.getOrDefault(dataId, Collections.emptyList());
            List<Map<String, String>> partitions =
                    parsePartitionList(helper.getOptions().get(PARTITION_LIST));
            DataType producedDataType = context.getPhysicalRowDataType();
            // pushing project into scan will prune schema and we have to get the mapping between
            // partition and row
            Map<Map<String, String>, Collection<Row>> partition2Rows;
            if (!partitions.isEmpty()) {
                partition2Rows = mapPartitionToRow(producedDataType, data, partitions);
            } else {
                // put all data into one partition
                partitions = Collections.emptyList();
                partition2Rows = new HashMap<>();
                partition2Rows.put(Collections.emptyMap(), data);
            }

            if (!enableProjectionPushDown) {
                return new TestValuesScanTableSourceWithoutProjectionPushDown(
                        producedDataType,
                        changelogMode,
                        boundedness,
                        terminating,
                        runtimeSource,
                        failingSource,
                        partition2Rows,
                        nestedProjectionSupported,
                        null,
                        Collections.emptyList(),
                        filterableFieldsSet,
                        dynamicFilteringFieldsSet,
                        numElementToSkip,
                        Long.MAX_VALUE,
                        partitions,
                        readableMetadata,
                        null,
                        parallelism,
                        enableAggregatePushDown);
            }

            if (enableVectorSearch) {
                return new TestValuesVectorSearchTableSourceWithoutProjectionPushDown(
                        producedDataType,
                        changelogMode,
                        boundedness,
                        terminating,
                        runtimeSource,
                        failingSource,
                        partition2Rows,
                        nestedProjectionSupported,
                        null,
                        Collections.emptyList(),
                        filterableFieldsSet,
                        dynamicFilteringFieldsSet,
                        numElementToSkip,
                        Long.MAX_VALUE,
                        partitions,
                        readableMetadata,
                        null,
                        parallelism,
                        enableAggregatePushDown,
                        isAsync,
                        helper.getOptions().get(LATENCY));
            }

            if (disableLookup) {
                if (enableWatermarkPushDown) {
                    TestValuesScanTableSourceWithWatermarkPushDown source =
                            new TestValuesScanTableSourceWithWatermarkPushDown(
                                    producedDataType,
                                    changelogMode,
                                    terminating,
                                    runtimeSource,
                                    failingSource,
                                    partition2Rows,
                                    context.getObjectIdentifier().getObjectName(),
                                    nestedProjectionSupported,
                                    null,
                                    Collections.emptyList(),
                                    filterableFieldsSet,
                                    dynamicFilteringFieldsSet,
                                    numElementToSkip,
                                    Long.MAX_VALUE,
                                    partitions,
                                    readableMetadata,
                                    null,
                                    enableAggregatePushDown,
                                    sleepAfterElements,
                                    sleepTimeMillis);
                    source.setEnableMetadataFilterPushDown(enableMetadataFilterPushDown);
                    return source;
                } else {
                    TestValuesScanTableSource source =
                            new TestValuesScanTableSource(
                                    producedDataType,
                                    changelogMode,
                                    boundedness,
                                    terminating,
                                    runtimeSource,
                                    failingSource,
                                    partition2Rows,
                                    nestedProjectionSupported,
                                    null,
                                    Collections.emptyList(),
                                    filterableFieldsSet,
                                    dynamicFilteringFieldsSet,
                                    numElementToSkip,
                                    Long.MAX_VALUE,
                                    partitions,
                                    readableMetadata,
                                    null,
                                    enableAggregatePushDown);
                    source.setEnableMetadataFilterPushDown(enableMetadataFilterPushDown);
                    return source;
                }
            } else {
                Collection<Row> consumedData =
                        registeredConsumedData.getOrDefault(dataId, Collections.emptyList());
                if (enableCustomShuffle) {
                    return new TestValuesScanLookupTableSourceWithCustomShuffle(
                            context.getCatalogTable().getResolvedSchema().toPhysicalRowDataType(),
                            producedDataType,
                            changelogMode,
                            boundedness,
                            terminating,
                            runtimeSource,
                            failingSource,
                            partition2Rows,
                            consumedData,
                            isAsync,
                            lookupFunctionClass,
                            nestedProjectionSupported,
                            null,
                            Collections.emptyList(),
                            filterableFieldsSet,
                            dynamicFilteringFieldsSet,
                            numElementToSkip,
                            Long.MAX_VALUE,
                            partitions,
                            readableMetadata,
                            null,
                            cache,
                            reloadTrigger,
                            lookupThreshold,
                            enableAggregatePushDown,
                            customShuffleIsDeterministic,
                            customShuffleEmptyPartitioner,
                            context.getPrimaryKeyIndexes());
                } else {
                    return new TestValuesScanLookupTableSource(
                            context.getCatalogTable().getResolvedSchema().toPhysicalRowDataType(),
                            producedDataType,
                            changelogMode,
                            boundedness,
                            terminating,
                            runtimeSource,
                            failingSource,
                            partition2Rows,
                            consumedData,
                            isAsync,
                            lookupFunctionClass,
                            nestedProjectionSupported,
                            null,
                            Collections.emptyList(),
                            filterableFieldsSet,
                            dynamicFilteringFieldsSet,
                            numElementToSkip,
                            Long.MAX_VALUE,
                            partitions,
                            readableMetadata,
                            null,
                            cache,
                            reloadTrigger,
                            lookupThreshold,
                            enableAggregatePushDown,
                            context.getPrimaryKeyIndexes());
                }
            }
        } else {
            try {
                return InstantiationUtil.instantiate(
                        sourceClass,
                        DynamicTableSource.class,
                        Thread.currentThread().getContextClassLoader());
            } catch (FlinkException e) {
                throw new TableException("Can't instantiate class " + sourceClass, e);
            }
        }
    }

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);

        helper.validate();

        String sinkClass = helper.getOptions().get(TABLE_SINK_CLASS);
        boolean isInsertOnly = helper.getOptions().get(SINK_INSERT_ONLY);
        String runtimeSink = helper.getOptions().get(RUNTIME_SINK);
        int expectedNum = helper.getOptions().get(SINK_EXPECTED_MESSAGES_NUM);
        Integer parallelism = helper.getOptions().get(SINK_PARALLELISM);
        boolean dropLateEvent = helper.getOptions().get(SINK_DROP_LATE_EVENT);
        final Map<String, DataType> writableMetadata =
                convertToMetadataMap(
                        helper.getOptions().get(WRITABLE_METADATA), context.getClassLoader());
        final ChangelogMode changelogMode =
                Optional.ofNullable(helper.getOptions().get(SINK_CHANGELOG_MODE_ENFORCED))
                        .map(this::parseChangelogMode)
                        .orElse(null);

        final DataType consumedType = context.getCatalogTable().getSchema().toPhysicalRowDataType();

        final int[] primaryKeyIndices =
                TableSchemaUtils.getPrimaryKeyIndices(context.getCatalogTable().getSchema());
        TableSchema tableSchema =
                TableSchemaUtils.getPhysicalSchema(context.getCatalogTable().getSchema());

        boolean requireBucketCount = helper.getOptions().get(SINK_BUCKET_COUNT_REQUIRED);
        boolean supportsDeleteByKey = helper.getOptions().get(SINK_SUPPORTS_DELETE_BY_KEY);
        if (sinkClass.equals("DEFAULT")) {
            int rowTimeIndex =
                    validateAndExtractRowtimeIndex(
                            context.getCatalogTable(), dropLateEvent, isInsertOnly);
            return new TestValuesTableSink(
                    consumedType,
                    primaryKeyIndices,
                    context.getObjectIdentifier().getObjectName(),
                    isInsertOnly,
                    runtimeSink,
                    expectedNum,
                    writableMetadata,
                    parallelism,
                    changelogMode,
                    rowTimeIndex,
                    tableSchema,
                    requireBucketCount,
                    supportsDeleteByKey,
                    null);
        } else {
            try {
                return InstantiationUtil.instantiate(
                        sinkClass,
                        DynamicTableSink.class,
                        Thread.currentThread().getContextClassLoader());
            } catch (FlinkException e) {
                throw new TableException("Can't instantiate class " + sinkClass, e);
            }
        }
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return Collections.emptySet();
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return new HashSet<>(
                Arrays.asList(
                        DATA_ID,
                        CHANGELOG_MODE,
                        BOUNDED,
                        TERMINATING,
                        RUNTIME_SOURCE,
                        TABLE_SOURCE_CLASS,
                        FAILING_SOURCE,
                        LOOKUP_FUNCTION_CLASS,
                        LOOKUP_THRESHOLD,
                        ASYNC_ENABLED,
                        DISABLE_LOOKUP,
                        ENABLE_VECTOR_SEARCH,
                        TABLE_SOURCE_CLASS,
                        TABLE_SINK_CLASS,
                        SINK_INSERT_ONLY,
                        RUNTIME_SINK,
                        SINK_EXPECTED_MESSAGES_NUM,
                        ENABLE_PROJECTION_PUSH_DOWN,
                        ENABLE_AGGREGATE_PUSH_DOWN,
                        NESTED_PROJECTION_SUPPORTED,
                        FILTERABLE_FIELDS,
                        DYNAMIC_FILTERING_FIELDS,
                        PARTITION_LIST,
                        READABLE_METADATA,
                        SINK_PARALLELISM,
                        SINK_CHANGELOG_MODE_ENFORCED,
                        WRITABLE_METADATA,
                        ENABLE_WATERMARK_PUSH_DOWN,
                        ENABLE_METADATA_FILTER_PUSH_DOWN,
                        SINK_DROP_LATE_EVENT,
                        SINK_BUCKET_COUNT_REQUIRED,
                        SINK_SUPPORTS_DELETE_BY_KEY,
                        SOURCE_PRODUCES_DELETE_BY_KEY,
                        SOURCE_NUM_ELEMENT_TO_SKIP,
                        SOURCE_SLEEP_AFTER_ELEMENTS,
                        SOURCE_SLEEP_TIME,
                        SOURCE_PARALLELISM,
                        ENABLE_CUSTOM_SHUFFLE,
                        CUSTOM_SHUFFLE_DETERMINISTIC,
                        CUSTOM_SHUFFLE_EMPTY_PARTITIONER,
                        INTERNAL_DATA,
                        CACHE_TYPE,
                        PARTIAL_CACHE_EXPIRE_AFTER_ACCESS,
                        PARTIAL_CACHE_EXPIRE_AFTER_WRITE,
                        PARTIAL_CACHE_CACHE_MISSING_KEY,
                        PARTIAL_CACHE_MAX_ROWS,
                        FULL_CACHE_RELOAD_STRATEGY,
                        FULL_CACHE_PERIODIC_RELOAD_INTERVAL,
                        FULL_CACHE_PERIODIC_RELOAD_SCHEDULE_MODE,
                        FULL_CACHE_TIMED_RELOAD_ISO_TIME,
                        FULL_CACHE_TIMED_RELOAD_INTERVAL_IN_DAYS,
                        LATENCY));
    }

    private static int validateAndExtractRowtimeIndex(
            CatalogTable sinkTable, boolean dropLateEvent, boolean isInsertOnly) {
        if (!dropLateEvent) {
            return -1;
        } else if (!isInsertOnly) {
            throw new ValidationException(
                    "Option 'sink.drop-late-event' only works for insert-only sink now.");
        }
        TableSchema schema = sinkTable.getSchema();
        List<WatermarkSpec> watermarkSpecs = schema.getWatermarkSpecs();
        if (watermarkSpecs.size() == 0) {
            throw new ValidationException(
                    "Please define the watermark in the schema that is used to indicate the rowtime column. "
                            + "The sink function will compare the rowtime and the current watermark to determine whether the event is late.");
        }
        String rowtimeName = watermarkSpecs.get(0).getRowtimeAttribute();
        return Arrays.asList(schema.getFieldNames()).indexOf(rowtimeName);
    }

    private static List<Map<String, String>> parsePartitionList(List<String> stringPartitions) {
        return stringPartitions.stream()
                .map(
                        partition -> {
                            Map<String, String> spec = new HashMap<>();
                            Arrays.stream(partition.split(","))
                                    .forEach(
                                            pair -> {
                                                String[] split = pair.split(":");
                                                spec.put(split[0].trim(), split[1].trim());
                                            });
                            return spec;
                        })
                .collect(Collectors.toList());
    }

    private static Map<Map<String, String>, Collection<Row>> mapPartitionToRow(
            DataType producedDataType, Collection<Row> rows, List<Map<String, String>> partitions) {
        Map<Map<String, String>, Collection<Row>> map = new HashMap<>();
        for (Map<String, String> partition : partitions) {
            map.put(partition, new ArrayList<>());
        }
        List<String> fieldNames = DataTypeUtils.flattenToNames(producedDataType);
        for (Row row : rows) {
            for (Map<String, String> partition : partitions) {
                boolean match = true;
                for (Map.Entry<String, String> entry : partition.entrySet()) {
                    int index = fieldNames.indexOf(entry.getKey());
                    if (index < 0) {
                        throw new IllegalArgumentException(
                                String.format(
                                        "Illegal partition list: partition key %s is not found in schema.",
                                        entry.getKey()));
                    }
                    if (entry.getValue() != null) {
                        if (row.getField(index) == null) {
                            match = false;
                        } else {
                            match =
                                    entry.getValue()
                                            .equals(
                                                    Objects.requireNonNull(row.getField(index))
                                                            .toString());
                        }
                    } else {
                        match = row.getField(index) == null;
                    }
                    if (!match) {
                        break;
                    }
                }
                if (match) {
                    map.get(partition).add(row);
                    break;
                }
            }
        }
        return map;
    }

    private ChangelogMode parseChangelogMode(String string) {
        return parseChangelogMode(string, false);
    }

    private ChangelogMode parseChangelogMode(String string, boolean producesDeleteByKey) {
        ChangelogMode.Builder builder = ChangelogMode.newBuilder();
        for (String split : string.split(",")) {
            switch (split.trim()) {
                case "I":
                    builder.addContainedKind(RowKind.INSERT);
                    break;
                case "UB":
                    builder.addContainedKind(RowKind.UPDATE_BEFORE);
                    break;
                case "UA":
                    builder.addContainedKind(RowKind.UPDATE_AFTER);
                    break;
                case "D":
                    builder.addContainedKind(RowKind.DELETE);
                    break;
                default:
                    throw new IllegalArgumentException("Invalid ChangelogMode string: " + string);
            }
        }
        builder.keyOnlyDeletes(producesDeleteByKey);
        return builder.build();
    }

    private static Map<String, DataType> convertToMetadataMap(
            Map<String, String> metadataOption, ClassLoader classLoader) {
        return metadataOption.keySet().stream()
                .sorted()
                .collect(
                        Collectors.toMap(
                                Function.identity(),
                                key -> {
                                    final String typeString = metadataOption.get(key);
                                    final LogicalType type =
                                            LogicalTypeParser.parse(typeString, classLoader);
                                    return TypeConversions.fromLogicalToDataType(type);
                                },
                                (u, v) -> {
                                    throw new IllegalStateException();
                                },
                                LinkedHashMap::new));
    }

    // --------------------------------------------------------------------------------------------
    // Table sources
    // --------------------------------------------------------------------------------------------

    /** Values {@link ScanTableSource} for testing that disables projection push down. */
    private static class TestValuesScanTableSourceWithoutProjectionPushDown
            implements ScanTableSource,
                    SupportsFilterPushDown,
                    SupportsLimitPushDown,
                    SupportsPartitionPushDown,
                    SupportsReadingMetadata,
                    SupportsAggregatePushDown,
                    SupportsDynamicFiltering {

        protected DataType producedDataType;
        protected final ChangelogMode changelogMode;
        protected final Boundedness boundedness;
        protected final TerminatingLogic terminating;
        protected final String runtimeSource;
        protected final boolean failingSource;
        protected Map<Map<String, String>, Collection<Row>> data;

        protected final boolean nestedProjectionSupported;
        protected @Nullable int[][] projectedPhysicalFields;
        protected List<ResolvedExpression> filterPredicates;
        protected final Set<String> filterableFields;
        protected final Set<String> dynamicFilteringFields;
        protected long limit;
        protected int numElementToSkip;
        protected List<Map<String, String>> allPartitions;
        protected final Map<String, DataType> readableMetadata;
        protected @Nullable int[] projectedMetadataFields;
        protected final boolean enableAggregatePushDown;
        protected boolean enableMetadataFilterPushDown;

        private @Nullable int[] groupingSet;
        private List<AggregateExpression> aggregateExpressions;
        private List<String> acceptedPartitionFilterFields;
        protected final Integer parallelism;

        private TestValuesScanTableSourceWithoutProjectionPushDown(
                DataType producedDataType,
                ChangelogMode changelogMode,
                Boundedness boundedness,
                TerminatingLogic terminating,
                String runtimeSource,
                boolean failingSource,
                Map<Map<String, String>, Collection<Row>> data,
                boolean nestedProjectionSupported,
                @Nullable int[][] projectedPhysicalFields,
                List<ResolvedExpression> filterPredicates,
                Set<String> filterableFields,
                Set<String> dynamicFilteringFields,
                int numElementToSkip,
                long limit,
                List<Map<String, String>> allPartitions,
                Map<String, DataType> readableMetadata,
                @Nullable int[] projectedMetadataFields,
                @Nullable Integer parallelism,
                boolean enableAggregatePushDown) {
            this.producedDataType = producedDataType;
            this.changelogMode = changelogMode;
            this.boundedness = boundedness;
            this.terminating = terminating;
            this.runtimeSource = runtimeSource;
            this.failingSource = failingSource;
            this.data = data;
            this.nestedProjectionSupported = nestedProjectionSupported;
            this.projectedPhysicalFields = projectedPhysicalFields;
            this.filterPredicates = filterPredicates;
            this.filterableFields = filterableFields;
            this.dynamicFilteringFields = dynamicFilteringFields;
            this.numElementToSkip = numElementToSkip;
            this.limit = limit;
            this.allPartitions = allPartitions;
            this.readableMetadata = readableMetadata;
            this.projectedMetadataFields = projectedMetadataFields;
            this.groupingSet = null;
            this.aggregateExpressions = Collections.emptyList();
            this.parallelism = parallelism;
            this.enableAggregatePushDown = enableAggregatePushDown;
        }

        @Override
        public ChangelogMode getChangelogMode() {
            return changelogMode;
        }

        @Override
        public ScanRuntimeProvider getScanRuntimeProvider(ScanContext runtimeProviderContext) {
            TypeInformation<RowData> type =
                    runtimeProviderContext.createTypeInformation(producedDataType);
            TypeSerializer<RowData> serializer = type.createSerializer(new SerializerConfigImpl());
            DataStructureConverter converter =
                    runtimeProviderContext.createDataStructureConverter(producedDataType);
            converter.open(
                    RuntimeConverter.Context.create(TestValuesTableFactory.class.getClassLoader()));

            switch (runtimeSource) {
                case "SourceFunction":
                    try {
                        checkArgument(
                                terminating == TerminatingLogic.FINITE,
                                "Values Source doesn't support infinite SourceFunction.");
                        Collection<RowData> values = convertToRowData(converter);
                        final SourceFunction<RowData> sourceFunction;
                        if (failingSource) {
                            sourceFunction =
                                    new FailingCollectionSource<>(
                                            serializer, values, values.size() / 2);
                        } else {
                            sourceFunction = new FromElementsFunction<>(serializer, values);
                        }
                        return SourceFunctionProvider.of(
                                sourceFunction, boundedness == Boundedness.BOUNDED, parallelism);
                    } catch (IOException e) {
                        throw new TableException("Fail to init source function", e);
                    }
                case "InputFormat":
                    checkArgument(
                            !failingSource,
                            "Values InputFormat Source doesn't support as failing source.");
                    checkArgument(
                            terminating == TerminatingLogic.FINITE,
                            "Values Source doesn't support infinite InputFormat.");
                    Collection<RowData> values = convertToRowData(converter);
                    return InputFormatProvider.of(
                            new CollectionInputFormat<>(values, serializer), parallelism);
                case "DataStream":
                    checkArgument(
                            !failingSource,
                            "Values DataStream Source doesn't support as failing source.");
                    checkArgument(
                            terminating == TerminatingLogic.FINITE,
                            "Values Source doesn't support infinite DataStream.");
                    try {
                        Collection<RowData> values2 = convertToRowData(converter);
                        FromElementsFunction<RowData> function =
                                new FromElementsFunction<>(serializer, values2);
                        return new DataStreamScanProvider() {
                            @Override
                            public DataStream<RowData> produceDataStream(
                                    ProviderContext providerContext,
                                    StreamExecutionEnvironment execEnv) {
                                DataStreamSource<RowData> sourceStream =
                                        execEnv.addSource(function);
                                providerContext
                                        .generateUid("source-function")
                                        .ifPresent(sourceStream::uid);
                                return sourceStream;
                            }

                            @Override
                            public Optional<Integer> getParallelism() {
                                return Optional.ofNullable(parallelism);
                            }

                            @Override
                            public boolean isBounded() {
                                return boundedness == Boundedness.BOUNDED;
                            }
                        };
                    } catch (IOException e) {
                        throw new TableException("Fail to init data stream source", e);
                    }
                case "NewSource":
                    checkArgument(
                            !failingSource, "Values Source doesn't support as failing new source.");
                    if (acceptedPartitionFilterFields == null
                            || acceptedPartitionFilterFields.isEmpty()) {
                        Collection<RowData> values2 = convertToRowData(converter);
                        return SourceProvider.of(
                                new ValuesSource(terminating, boundedness, values2, serializer),
                                parallelism);
                    } else {
                        Map<Map<String, String>, Collection<RowData>> partitionValues =
                                convertToPartitionedRowData(converter);
                        DynamicFilteringValuesSource source =
                                new DynamicFilteringValuesSource(
                                        terminating,
                                        boundedness,
                                        partitionValues,
                                        serializer,
                                        acceptedPartitionFilterFields);
                        return SourceProvider.of(source, parallelism);
                    }
                default:
                    throw new IllegalArgumentException(
                            "Unsupported runtime source class: " + runtimeSource);
            }
        }

        @Override
        public Result applyFilters(List<ResolvedExpression> filters) {
            List<ResolvedExpression> acceptedFilters = new ArrayList<>();
            List<ResolvedExpression> remainingFilters = new ArrayList<>();
            for (ResolvedExpression expr : filters) {
                if (FilterUtils.shouldPushDown(expr, filterableFields)) {
                    acceptedFilters.add(expr);
                } else {
                    remainingFilters.add(expr);
                }
            }
            this.filterPredicates = acceptedFilters;

            this.data = filterAllData(this.data);

            return Result.of(acceptedFilters, remainingFilters);
        }

        private Function<String, Object> getValueGetter(Row row) {
            final List<String> fieldNames = DataTypeUtils.flattenToNames(producedDataType);
            return fieldName -> {
                int idx = fieldNames.indexOf(fieldName);
                return row.getField(idx);
            };
        }

        private Function<int[], Object> getNestedValueGetter(Row row) {
            return fieldIndices -> {
                Object current = row;
                for (int i = 0; i < fieldIndices.length - 1; i++) {
                    current = ((Row) current).getField(fieldIndices[i]);
                }
                return ((Row) current).getField(fieldIndices[fieldIndices.length - 1]);
            };
        }

        @Override
        public DynamicTableSource copy() {
            return new TestValuesScanTableSourceWithoutProjectionPushDown(
                    producedDataType,
                    changelogMode,
                    boundedness,
                    terminating,
                    runtimeSource,
                    failingSource,
                    data,
                    nestedProjectionSupported,
                    projectedPhysicalFields,
                    filterPredicates,
                    filterableFields,
                    dynamicFilteringFields,
                    numElementToSkip,
                    limit,
                    allPartitions,
                    readableMetadata,
                    projectedMetadataFields,
                    parallelism,
                    enableAggregatePushDown);
        }

        @Override
        public String asSummaryString() {
            return "TestValues";
        }

        protected Collection<RowData> convertToRowData(DataStructureConverter converter) {
            List<RowData> result = new ArrayList<>();
            for (Collection<RowData> rowData : convertToPartitionedRowData(converter).values()) {
                result.addAll(rowData);
            }
            return result;
        }

        protected Map<Map<String, String>, Collection<RowData>> convertToPartitionedRowData(
                DataStructureConverter converter) {
            Map<Map<String, String>, Collection<RowData>> result = new HashMap<>();
            int size = 0;
            int numSkipped = 0;
            for (Map<String, String> partition : data.keySet()) {
                List<RowData> partitionResult = new ArrayList<>();
                result.put(partition, partitionResult);

                Collection<Row> rowsInPartition = data.get(partition);

                // handle element skipping
                int numToSkipInPartition = 0;
                if (numSkipped < numElementToSkip) {
                    numToSkipInPartition =
                            Math.min(rowsInPartition.size(), numElementToSkip - numSkipped);
                }
                numSkipped += numToSkipInPartition;

                // handle projection
                // Now we don't do it in applyProjections and applyReadableMetadata like
                // applyPartitions and applyFilters, Because in periods before we can't confirm the
                // final fields.
                List<Row> rowsRetained =
                        rowsInPartition.stream()
                                .skip(numToSkipInPartition)
                                .map(
                                        row -> {
                                            Row projectedRow = projectRow(row);
                                            projectedRow.setKind(row.getKind());
                                            return projectedRow;
                                        })
                                .collect(Collectors.toList());

                // handle aggregates
                if (!aggregateExpressions.isEmpty()) {
                    rowsRetained = applyAggregatesToRows(rowsRetained);
                }

                // handle row data
                for (Row row : rowsRetained) {
                    final RowData rowData = (RowData) converter.toInternal(row);
                    if (rowData != null) {
                        rowData.setRowKind(row.getKind());
                        partitionResult.add(rowData);
                        size++;
                    }

                    // handle limit. No aggregates will be pushed down when there is a limit.
                    if (size >= limit) {
                        return result;
                    }
                }
            }

            return result;
        }

        private List<Row> applyAggregatesToRows(List<Row> rows) {
            if (groupingSet != null && groupingSet.length > 0) {
                // has group by, group firstly
                Map<Row, List<Row>> buffer = new HashMap<>();
                for (Row row : rows) {
                    Row bufferKey = new Row(groupingSet.length);
                    for (int i = 0; i < groupingSet.length; i++) {
                        bufferKey.setField(i, row.getField(groupingSet[i]));
                    }
                    if (buffer.containsKey(bufferKey)) {
                        buffer.get(bufferKey).add(row);
                    } else {
                        buffer.put(bufferKey, new ArrayList<>(Collections.singletonList(row)));
                    }
                }
                List<Row> result = new ArrayList<>();
                for (Map.Entry<Row, List<Row>> entry : buffer.entrySet()) {
                    result.add(Row.join(entry.getKey(), accumulateRows(entry.getValue())));
                }
                return result;
            } else {
                return Collections.singletonList(accumulateRows(rows));
            }
        }

        // can only apply sum/sum0/avg function for long type fields for testing
        private Row accumulateRows(List<Row> rows) {
            Row result = new Row(aggregateExpressions.size());
            for (int i = 0; i < aggregateExpressions.size(); i++) {
                FunctionDefinition aggFunction =
                        aggregateExpressions.get(i).getFunctionDefinition();
                List<FieldReferenceExpression> arguments = aggregateExpressions.get(i).getArgs();
                if (aggFunction instanceof MinAggFunction) {
                    int argIndex = arguments.get(0).getFieldIndex();
                    Row minRow =
                            rows.stream()
                                    .min(Comparator.comparing(row -> row.getFieldAs(argIndex)))
                                    .orElse(null);
                    result.setField(i, minRow != null ? minRow.getField(argIndex) : null);
                } else if (aggFunction instanceof MaxAggFunction) {
                    int argIndex = arguments.get(0).getFieldIndex();
                    Row maxRow =
                            rows.stream()
                                    .max(Comparator.comparing(row -> row.getFieldAs(argIndex)))
                                    .orElse(null);
                    result.setField(i, maxRow != null ? maxRow.getField(argIndex) : null);
                } else if (aggFunction instanceof SumAggFunction) {
                    int argIndex = arguments.get(0).getFieldIndex();
                    Object finalSum =
                            rows.stream()
                                    .filter(row -> row.getField(argIndex) != null)
                                    .mapToLong(row -> row.getFieldAs(argIndex))
                                    .sum();

                    boolean allNull = rows.stream().noneMatch(r -> r.getField(argIndex) != null);
                    result.setField(i, allNull ? null : finalSum);
                } else if (aggFunction instanceof Sum0AggFunction) {
                    int argIndex = arguments.get(0).getFieldIndex();
                    Object finalSum0 =
                            rows.stream()
                                    .filter(row -> row.getField(argIndex) != null)
                                    .mapToLong(row -> row.getFieldAs(argIndex))
                                    .sum();
                    result.setField(i, finalSum0);
                } else if (aggFunction instanceof CountAggFunction) {
                    int argIndex = arguments.get(0).getFieldIndex();
                    long count = rows.stream().filter(r -> r.getField(argIndex) != null).count();
                    result.setField(i, count);
                } else if (aggFunction instanceof Count1AggFunction) {
                    result.setField(i, (long) rows.size());
                }
            }
            return result;
        }

        private Map<Map<String, String>, Collection<Row>> filterAllData(
                Map<Map<String, String>, Collection<Row>> allData) {
            final Map<Map<String, String>, Collection<Row>> result = new HashMap<>();

            for (Map<String, String> partition : allData.keySet()) {
                List<Row> remainData = new ArrayList<>();
                for (Row row : allData.get(partition)) {
                    boolean isRetained =
                            FilterUtils.isRetainedAfterApplyingFilterPredicates(
                                    filterPredicates,
                                    getValueGetter(row),
                                    getNestedValueGetter(row));
                    if (isRetained) {
                        remainData.add(row);
                    }
                }
                result.put(partition, remainData);
            }
            return result;
        }

        private Row projectRow(Row row) {
            if (projectedPhysicalFields == null) {
                return row;
            }
            int originPhysicalSize = row.getArity() - readableMetadata.size();
            int newLength =
                    projectedPhysicalFields.length
                            + (projectedMetadataFields == null
                                    ? 0
                                    : projectedMetadataFields.length);
            Object[] newValues = new Object[newLength];
            for (int i = 0; i < projectedPhysicalFields.length; i++) {
                Object field = row;
                for (int dim : projectedPhysicalFields[i]) {
                    if (field == null) {
                        break;
                    }
                    field = ((Row) field).getField(dim);
                }
                newValues[i] = field;
            }
            for (int i = projectedPhysicalFields.length; i < newValues.length; i++) {
                newValues[i] =
                        row.getField(
                                projectedMetadataFields[i - projectedPhysicalFields.length]
                                        + originPhysicalSize);
            }
            return Row.of(newValues);
        }

        @Override
        public Optional<List<Map<String, String>>> listPartitions() {
            if (allPartitions.isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(allPartitions);
        }

        @Override
        public void applyPartitions(List<Map<String, String>> remainingPartitions) {
            // remainingPartition is non-nullable.
            if (allPartitions.isEmpty()) {
                // read partitions from catalog
                if (!remainingPartitions.isEmpty()) {
                    // map data into partitions
                    this.allPartitions = remainingPartitions;
                    this.data =
                            mapPartitionToRow(
                                    producedDataType,
                                    data.get(Collections.EMPTY_MAP),
                                    remainingPartitions);
                } else {
                    // we will read data from Collections.emptyList() if allPartitions is empty.
                    // therefore, we should clear all data manually.
                    remainingPartitions = Collections.singletonList(Collections.emptyMap());
                    this.data.put(Collections.emptyMap(), Collections.emptyList());
                }

            } else {
                this.allPartitions = remainingPartitions;
                if (remainingPartitions.isEmpty()) {
                    remainingPartitions = Collections.singletonList(Collections.emptyMap());
                }
            }
            // only keep the data in the remaining partitions
            this.data = pruneDataByRemainingPartitions(remainingPartitions, this.data);
        }

        private Map<Map<String, String>, Collection<Row>> pruneDataByRemainingPartitions(
                List<Map<String, String>> remainingPartitions,
                Map<Map<String, String>, Collection<Row>> allData) {
            Map<Map<String, String>, Collection<Row>> result = new HashMap<>();
            for (Map<String, String> remainingPartition : remainingPartitions) {
                result.put(
                        remainingPartition,
                        allData.getOrDefault(remainingPartition, Collections.emptyList()));
            }
            return result;
        }

        @Override
        public boolean applyAggregates(
                List<int[]> groupingSets,
                List<AggregateExpression> aggregateExpressions,
                DataType producedDataType) {
            if (!enableAggregatePushDown) {
                return false;
            }
            // This TestValuesScanTableSource only supports single group aggregate ar present.
            if (groupingSets.size() > 1) {
                return false;
            }
            List<AggregateExpression> aggExpressions = new ArrayList<>();
            for (AggregateExpression aggExpression : aggregateExpressions) {
                FunctionDefinition functionDefinition = aggExpression.getFunctionDefinition();
                if (!(functionDefinition instanceof MinAggFunction
                        || functionDefinition instanceof MaxAggFunction
                        || functionDefinition instanceof SumAggFunction
                        || functionDefinition instanceof Sum0AggFunction
                        || functionDefinition instanceof CountAggFunction
                        || functionDefinition instanceof Count1AggFunction)) {
                    return false;
                }
                if (aggExpression.getFilterExpression().isPresent()
                        || aggExpression.isApproximate()
                        || aggExpression.isDistinct()) {
                    return false;
                }

                // only Long data type is supported in this unit test expect count()
                if (aggExpression.getArgs().stream()
                        .anyMatch(
                                field ->
                                        !(field.getOutputDataType().getLogicalType()
                                                        instanceof BigIntType)
                                                && !(functionDefinition instanceof CountAggFunction
                                                        || functionDefinition
                                                                instanceof Count1AggFunction))) {
                    return false;
                }

                aggExpressions.add(aggExpression);
            }
            this.groupingSet = groupingSets.get(0);
            this.aggregateExpressions = aggExpressions;
            this.producedDataType = producedDataType;
            return true;
        }

        @Override
        public void applyLimit(long limit) {
            this.limit = limit;
        }

        @Override
        public Map<String, DataType> listReadableMetadata() {
            return readableMetadata;
        }

        @Override
        public void applyReadableMetadata(
                List<String> remainingMetadataKeys, DataType newProducedDataType) {
            producedDataType = newProducedDataType;
            final List<String> allMetadataKeys = new ArrayList<>(listReadableMetadata().keySet());
            projectedMetadataFields =
                    remainingMetadataKeys.stream().mapToInt(allMetadataKeys::indexOf).toArray();
        }

        @Override
        public boolean supportsMetadataFilterPushDown() {
            return enableMetadataFilterPushDown;
        }

        @Override
        public SupportsReadingMetadata.MetadataFilterResult applyMetadataFilters(
                List<ResolvedExpression> metadataFilters) {
            return SupportsReadingMetadata.MetadataFilterResult.of(
                    metadataFilters, Collections.emptyList());
        }

        void setEnableMetadataFilterPushDown(boolean enable) {
            this.enableMetadataFilterPushDown = enable;
        }

        @Override
        public List<String> listAcceptedFilterFields() {
            return new ArrayList<>(dynamicFilteringFields);
        }

        @Override
        public void applyDynamicFiltering(List<String> candidateFilterFields) {
            acceptedPartitionFilterFields = candidateFilterFields;
        }
    }

    /** Values {@link ScanTableSource} for testing that supports projection push down. */
    private static class TestValuesScanTableSource
            extends TestValuesScanTableSourceWithoutProjectionPushDown
            implements SupportsProjectionPushDown {

        private TestValuesScanTableSource(
                DataType producedDataType,
                ChangelogMode changelogMode,
                Boundedness boundedness,
                TerminatingLogic terminating,
                String runtimeSource,
                boolean failingSource,
                Map<Map<String, String>, Collection<Row>> data,
                boolean nestedProjectionSupported,
                @Nullable int[][] projectedPhysicalFields,
                List<ResolvedExpression> filterPredicates,
                Set<String> filterableFields,
                Set<String> dynamicFilteringFields,
                int numElementToSkip,
                long limit,
                List<Map<String, String>> allPartitions,
                Map<String, DataType> readableMetadata,
                @Nullable int[] projectedMetadataFields,
                boolean enableAggregatePushDown) {
            super(
                    producedDataType,
                    changelogMode,
                    boundedness,
                    terminating,
                    runtimeSource,
                    failingSource,
                    data,
                    nestedProjectionSupported,
                    projectedPhysicalFields,
                    filterPredicates,
                    filterableFields,
                    dynamicFilteringFields,
                    numElementToSkip,
                    limit,
                    allPartitions,
                    readableMetadata,
                    projectedMetadataFields,
                    null,
                    enableAggregatePushDown);
        }

        @Override
        public DynamicTableSource copy() {
            TestValuesScanTableSource copy =
                    new TestValuesScanTableSource(
                            producedDataType,
                            changelogMode,
                            boundedness,
                            terminating,
                            runtimeSource,
                            failingSource,
                            data,
                            nestedProjectionSupported,
                            projectedPhysicalFields,
                            filterPredicates,
                            filterableFields,
                            dynamicFilteringFields,
                            numElementToSkip,
                            limit,
                            allPartitions,
                            readableMetadata,
                            projectedMetadataFields,
                            enableAggregatePushDown);
            copy.setEnableMetadataFilterPushDown(enableMetadataFilterPushDown);
            return copy;
        }

        @Override
        public boolean supportsNestedProjection() {
            return nestedProjectionSupported;
        }

        @Override
        public void applyProjection(int[][] projectedFields, DataType producedDataType) {
            this.producedDataType = producedDataType;
            this.projectedPhysicalFields = projectedFields;
            // we can't immediately project the data here,
            // because ReadingMetadataSpec may bring new fields
        }
    }

    /** Values {@link ScanTableSource} for testing that supports watermark push down. */
    private static class TestValuesScanTableSourceWithWatermarkPushDown
            extends TestValuesScanTableSource
            implements SupportsWatermarkPushDown, SupportsSourceWatermark {
        private final String tableName;
        private final int sleepAfterElements;
        private final long sleepTimeMillis;

        private WatermarkStrategy<RowData> watermarkStrategy = WatermarkStrategy.noWatermarks();

        private TestValuesScanTableSourceWithWatermarkPushDown(
                DataType producedDataType,
                ChangelogMode changelogMode,
                TerminatingLogic terminating,
                String runtimeSource,
                boolean failingSource,
                Map<Map<String, String>, Collection<Row>> data,
                String tableName,
                boolean nestedProjectionSupported,
                @Nullable int[][] projectedPhysicalFields,
                List<ResolvedExpression> filterPredicates,
                Set<String> filterableFields,
                Set<String> dynamicFilteringFields,
                int numElementToSkip,
                long limit,
                List<Map<String, String>> allPartitions,
                Map<String, DataType> readableMetadata,
                @Nullable int[] projectedMetadataFields,
                boolean enableAggregatePushDown,
                int sleepAfterElements,
                long sleepTimeMillis) {
            super(
                    producedDataType,
                    changelogMode,
                    Boundedness.CONTINUOUS_UNBOUNDED,
                    terminating,
                    runtimeSource,
                    failingSource,
                    data,
                    nestedProjectionSupported,
                    projectedPhysicalFields,
                    filterPredicates,
                    filterableFields,
                    dynamicFilteringFields,
                    numElementToSkip,
                    limit,
                    allPartitions,
                    readableMetadata,
                    projectedMetadataFields,
                    enableAggregatePushDown);
            this.tableName = tableName;
            this.sleepAfterElements = sleepAfterElements;
            this.sleepTimeMillis = sleepTimeMillis;
        }

        @Override
        public void applyWatermark(WatermarkStrategy<RowData> watermarkStrategy) {
            this.watermarkStrategy = watermarkStrategy;
        }

        @Override
        public void applySourceWatermark() {
            this.watermarkStrategy = WatermarkStrategy.noWatermarks();
        }

        @Override
        public ScanRuntimeProvider getScanRuntimeProvider(ScanContext runtimeProviderContext) {
            TypeInformation<RowData> type =
                    runtimeProviderContext.createTypeInformation(producedDataType);
            TypeSerializer<RowData> serializer = type.createSerializer(new SerializerConfigImpl());
            DataStructureConverter converter =
                    runtimeProviderContext.createDataStructureConverter(producedDataType);
            converter.open(
                    RuntimeConverter.Context.create(TestValuesTableFactory.class.getClassLoader()));
            Collection<RowData> values = convertToRowData(converter);
            try {
                return SourceFunctionProvider.of(
                        new TestValuesRuntimeFunctions.FromElementSourceFunctionWithWatermark(
                                tableName,
                                serializer,
                                values,
                                watermarkStrategy,
                                terminating,
                                sleepAfterElements,
                                sleepTimeMillis),
                        false);
            } catch (IOException e) {
                throw new TableException("Fail to init source function", e);
            }
        }

        @Override
        public DynamicTableSource copy() {
            final TestValuesScanTableSourceWithWatermarkPushDown newSource =
                    new TestValuesScanTableSourceWithWatermarkPushDown(
                            producedDataType,
                            changelogMode,
                            terminating,
                            runtimeSource,
                            failingSource,
                            data,
                            tableName,
                            nestedProjectionSupported,
                            projectedPhysicalFields,
                            filterPredicates,
                            filterableFields,
                            dynamicFilteringFields,
                            numElementToSkip,
                            limit,
                            allPartitions,
                            readableMetadata,
                            projectedMetadataFields,
                            enableAggregatePushDown,
                            sleepAfterElements,
                            sleepTimeMillis);
            newSource.watermarkStrategy = watermarkStrategy;
            newSource.setEnableMetadataFilterPushDown(enableMetadataFilterPushDown);
            return newSource;
        }
    }

    /**
     * Values {@link LookupTableSource} and {@link ScanTableSource} for testing.
     *
     * <p>Note: we separate the implementations for scan and lookup to make it possible to support a
     * scan source without lookup ability, e.g. testing temporal join changelog source.
     */
    private static class TestValuesScanLookupTableSource extends TestValuesScanTableSource
            implements LookupTableSource, SupportsDynamicFiltering {

        protected final @Nullable String lookupFunctionClass;
        protected final @Nullable LookupCache cache;
        protected final @Nullable CacheReloadTrigger reloadTrigger;
        protected final boolean isAsync;
        protected final int lookupThreshold;

        protected final DataType originType;

        protected final int[] primaryKeyIndices;
        protected final Collection<Row> consumedData;

        private TestValuesScanLookupTableSource(
                DataType originType,
                DataType producedDataType,
                ChangelogMode changelogMode,
                Boundedness boundedness,
                TerminatingLogic terminating,
                String runtimeSource,
                boolean failingSource,
                Map<Map<String, String>, Collection<Row>> data,
                Collection<Row> consumedData,
                boolean isAsync,
                @Nullable String lookupFunctionClass,
                boolean nestedProjectionSupported,
                int[][] projectedFields,
                List<ResolvedExpression> filterPredicates,
                Set<String> filterableFields,
                Set<String> dynamicFilteringFields,
                int numElementToSkip,
                long limit,
                List<Map<String, String>> allPartitions,
                Map<String, DataType> readableMetadata,
                @Nullable int[] projectedMetadataFields,
                @Nullable LookupCache cache,
                @Nullable CacheReloadTrigger reloadTrigger,
                int lookupThreshold,
                boolean enableAggregatePushDown,
                int[] primaryKeyIndices) {
            super(
                    producedDataType,
                    changelogMode,
                    boundedness,
                    terminating,
                    runtimeSource,
                    failingSource,
                    data,
                    nestedProjectionSupported,
                    projectedFields,
                    filterPredicates,
                    filterableFields,
                    dynamicFilteringFields,
                    numElementToSkip,
                    limit,
                    allPartitions,
                    readableMetadata,
                    projectedMetadataFields,
                    enableAggregatePushDown);
            this.originType = originType;
            this.lookupFunctionClass = lookupFunctionClass;
            this.isAsync = isAsync;
            this.cache = cache;
            this.reloadTrigger = reloadTrigger;
            this.lookupThreshold = lookupThreshold;
            this.primaryKeyIndices = primaryKeyIndices;
            this.consumedData = consumedData;
        }

        @SuppressWarnings({"unchecked", "rawtypes"})
        @Override
        public LookupRuntimeProvider getLookupRuntimeProvider(LookupContext context) {
            if (lookupFunctionClass != null) {
                // use the specified lookup function
                try {
                    Class<?> clazz = Class.forName(lookupFunctionClass);
                    Object udtf = InstantiationUtil.instantiate(clazz);
                    if (udtf instanceof LookupFunction) {
                        return LookupFunctionProvider.of((LookupFunction) udtf);
                    } else if (udtf instanceof AsyncLookupFunction) {
                        return AsyncLookupFunctionProvider.of((AsyncLookupFunction) udtf);
                    } else if (udtf instanceof TableFunction) {
                        return TableFunctionProvider.of((TableFunction) udtf);
                    } else {
                        return AsyncTableFunctionProvider.of((AsyncTableFunction) udtf);
                    }
                } catch (ClassNotFoundException e) {
                    throw new IllegalArgumentException(
                            "Could not instantiate class: " + lookupFunctionClass);
                }
            }

            int[] lookupIndices = Arrays.stream(context.getKeys()).mapToInt(k -> k[0]).toArray();
            Collection<Row> rows;
            if (allPartitions.equals(Collections.EMPTY_LIST)) {
                rows = data.getOrDefault(Collections.EMPTY_MAP, Collections.EMPTY_LIST);
            } else {
                rows = new ArrayList<>();
                allPartitions.forEach(
                        key -> rows.addAll(data.getOrDefault(key, new ArrayList<>())));
            }

            List<Row> data = new ArrayList<>(consumedData);
            data.addAll(rows);
            if (numElementToSkip > 0) {
                if (numElementToSkip >= data.size()) {
                    data = Collections.EMPTY_LIST;
                } else {
                    data = data.subList(numElementToSkip, data.size());
                }
            }
            if (nestedProjectionSupported) {
                throw new UnsupportedOperationException(
                        "nestedProjectionSupported is unsupported for lookup source currently.");
            }

            data = deduplicateDataByPk(data);

            DataStructureConverter converter = context.createDataStructureConverter(originType);
            RowType originRowType =
                    RowType.of(
                            originType.getLogicalType().getChildren().toArray(new LogicalType[0]));
            RowType producedRowType =
                    RowType.of(
                            producedDataType
                                    .getLogicalType()
                                    .getChildren()
                                    .toArray(new LogicalType[0]));
            Optional<GeneratedProjection> generatedProjection =
                    genProjection(originRowType, producedRowType);
            if (isAsync) {
                AsyncTestValueLookupFunction asyncLookupFunction =
                        getTestValuesAsyncLookupFunction(
                                data,
                                lookupIndices,
                                producedRowType,
                                converter,
                                generatedProjection);
                if (cache == null) {
                    return AsyncLookupFunctionProvider.of(asyncLookupFunction);
                } else {

                    return PartialCachingAsyncLookupProvider.of(asyncLookupFunction, cache);
                }
            } else {
                TestValuesLookupFunction lookupFunction =
                        getTestValuesLookupFunction(
                                data,
                                lookupIndices,
                                producedRowType,
                                converter,
                                generatedProjection);
                if (cache != null) {
                    return PartialCachingLookupProvider.of(lookupFunction, cache);
                } else if (reloadTrigger != null) {
                    DataFormatConverters.RowConverter rowConverter =
                            new DataFormatConverters.RowConverter(
                                    originType.getChildren().toArray(new DataType[] {}));
                    FullCacheTestInputFormat inputFormat =
                            new FullCacheTestInputFormat(data, generatedProjection, rowConverter);
                    return FullCachingLookupProvider.of(
                            InputFormatProvider.of(inputFormat), reloadTrigger);
                } else {
                    return LookupFunctionProvider.of(lookupFunction);
                }
            }
        }

        private List<Row> deduplicateDataByPk(List<Row> data) {
            if (primaryKeyIndices.length == 0) {
                return data;
            }
            // <pk, data>
            LinkedHashMap<Row, Row> pkMap = new LinkedHashMap<>();
            for (Row row : data) {
                Row pk = extractPk(row);
                RowKind originalRowKind = row.getKind();
                if (originalRowKind == RowKind.INSERT || originalRowKind == RowKind.UPDATE_AFTER) {
                    Row copiedRow = copyRow(row);
                    copiedRow.setKind(RowKind.INSERT);
                    pkMap.put(pk, copiedRow);
                } else {
                    pkMap.remove(pk);
                }
            }
            return new ArrayList<>(pkMap.values());
        }

        private Row copyRow(Row oldRow) {
            Row newRow = new Row(oldRow.getKind(), oldRow.getArity());
            for (int i = 0; i < newRow.getArity(); i++) {
                newRow.setField(i, oldRow.getField(i));
            }
            return newRow;
        }

        private Row extractPk(Row row) {
            Object[] pk = new Object[primaryKeyIndices.length];
            for (int i = 0; i < primaryKeyIndices.length; i++) {
                pk[i] = row.getField(primaryKeyIndices[i]);
            }
            return Row.of(pk);
        }

        /** Does not support nested projection. */
        private Optional<GeneratedProjection> genProjection(
                RowType originRowType, RowType producedRowType) {
            if (null == projectedPhysicalFields) {
                return Optional.empty();
            }
            CodeGeneratorContext context =
                    new CodeGeneratorContext(
                            new Configuration(), Thread.currentThread().getContextClassLoader());
            int[] mapping =
                    Arrays.stream(projectedPhysicalFields)
                            .mapToInt(levelOne -> levelOne[0])
                            .toArray();
            return Optional.of(
                    ProjectionCodeGenerator.generateProjection(
                            context,
                            "InternalProjection",
                            originRowType,
                            producedRowType,
                            mapping,
                            GenericRowData.class));
        }

        private AsyncTestValueLookupFunction getTestValuesAsyncLookupFunction(
                List<Row> data,
                int[] lookupIndices,
                RowType producedRowType,
                DataStructureConverter converter,
                Optional<GeneratedProjection> projection) {
            if (lookupThreshold > 0) {
                return new TestNoLookupUntilNthAccessAsyncLookupFunction(
                        data,
                        lookupIndices,
                        producedRowType,
                        converter,
                        projection,
                        lookupThreshold);
            }
            return new AsyncTestValueLookupFunction(
                    data, lookupIndices, producedRowType, converter, projection);
        }

        private TestValuesLookupFunction getTestValuesLookupFunction(
                List<Row> data,
                int[] lookupIndices,
                RowType producedRowType,
                DataStructureConverter converter,
                Optional<GeneratedProjection> generatedProjection) {
            if (lookupThreshold > 0) {
                return new TestNoLookupUntilNthAccessLookupFunction(
                        data,
                        lookupIndices,
                        producedRowType,
                        converter,
                        generatedProjection,
                        lookupThreshold);
            }
            return new TestValuesLookupFunction(
                    data, lookupIndices, producedRowType, converter, generatedProjection);
        }

        @Override
        public DynamicTableSource copy() {
            return new TestValuesScanLookupTableSource(
                    originType,
                    producedDataType,
                    changelogMode,
                    boundedness,
                    terminating,
                    runtimeSource,
                    failingSource,
                    data,
                    consumedData,
                    isAsync,
                    lookupFunctionClass,
                    nestedProjectionSupported,
                    projectedPhysicalFields,
                    filterPredicates,
                    filterableFields,
                    dynamicFilteringFields,
                    numElementToSkip,
                    limit,
                    allPartitions,
                    readableMetadata,
                    projectedMetadataFields,
                    cache,
                    reloadTrigger,
                    lookupThreshold,
                    enableAggregatePushDown,
                    primaryKeyIndices);
        }
    }

    /**
     * Values {@link LookupTableSource} and {@link ScanTableSource} supporting custom shuffle for
     * testing.
     */
    private static class TestValuesScanLookupTableSourceWithCustomShuffle
            extends TestValuesScanLookupTableSource implements SupportsLookupCustomShuffle {

        private final boolean customShuffleIsDeterministic;

        private final boolean customShuffleEmptyPartitioner;

        private TestValuesScanLookupTableSourceWithCustomShuffle(
                DataType originType,
                DataType producedDataType,
                ChangelogMode changelogMode,
                Boundedness boundedness,
                TerminatingLogic terminating,
                String runtimeSource,
                boolean failingSource,
                Map<Map<String, String>, Collection<Row>> data,
                Collection<Row> consumedData,
                boolean isAsync,
                @Nullable String lookupFunctionClass,
                boolean nestedProjectionSupported,
                int[][] projectedFields,
                List<ResolvedExpression> filterPredicates,
                Set<String> filterableFields,
                Set<String> dynamicFilteringFields,
                int numElementToSkip,
                long limit,
                List<Map<String, String>> allPartitions,
                Map<String, DataType> readableMetadata,
                @Nullable int[] projectedMetadataFields,
                @Nullable LookupCache cache,
                @Nullable CacheReloadTrigger reloadTrigger,
                int lookupThreshold,
                boolean enableAggregatePushDown,
                boolean customShuffleIsDeterministic,
                boolean customShuffleEmptyPartitioner,
                int[] primaryKeyIndices) {
            super(
                    originType,
                    producedDataType,
                    changelogMode,
                    boundedness,
                    terminating,
                    runtimeSource,
                    failingSource,
                    data,
                    consumedData,
                    isAsync,
                    lookupFunctionClass,
                    nestedProjectionSupported,
                    projectedFields,
                    filterPredicates,
                    filterableFields,
                    dynamicFilteringFields,
                    numElementToSkip,
                    limit,
                    allPartitions,
                    readableMetadata,
                    projectedMetadataFields,
                    cache,
                    reloadTrigger,
                    lookupThreshold,
                    enableAggregatePushDown,
                    primaryKeyIndices);
            this.customShuffleIsDeterministic = customShuffleIsDeterministic;
            this.customShuffleEmptyPartitioner = customShuffleEmptyPartitioner;
        }

        @Override
        public DynamicTableSource copy() {
            return new TestValuesScanLookupTableSourceWithCustomShuffle(
                    originType,
                    producedDataType,
                    changelogMode,
                    boundedness,
                    terminating,
                    runtimeSource,
                    failingSource,
                    data,
                    consumedData,
                    isAsync,
                    lookupFunctionClass,
                    nestedProjectionSupported,
                    projectedPhysicalFields,
                    filterPredicates,
                    filterableFields,
                    dynamicFilteringFields,
                    numElementToSkip,
                    limit,
                    allPartitions,
                    readableMetadata,
                    projectedMetadataFields,
                    cache,
                    reloadTrigger,
                    lookupThreshold,
                    enableAggregatePushDown,
                    customShuffleIsDeterministic,
                    customShuffleEmptyPartitioner,
                    primaryKeyIndices);
        }

        @Override
        public Optional<InputDataPartitioner> getPartitioner() {
            if (customShuffleEmptyPartitioner) {
                return Optional.empty();
            } else {
                return Optional.of(new TestCustomPartitioner(customShuffleIsDeterministic));
            }
        }
    }

    /** A mocked {@link LookupTableSource} for validation test. */
    public static class MockedLookupTableSource implements LookupTableSource {

        @Override
        public LookupRuntimeProvider getLookupRuntimeProvider(LookupContext context) {
            return null;
        }

        @Override
        public DynamicTableSource copy() {
            return null;
        }

        @Override
        public String asSummaryString() {
            return null;
        }
    }

    /** A mocked {@link VectorSearchTableSource} for validation test. */
    public static class MockedVectorSearchTableSource implements VectorSearchTableSource {
        @Override
        public VectorSearchRuntimeProvider getSearchRuntimeProvider(VectorSearchContext context) {
            return VectorSearchFunctionProvider.of(
                    new VectorSearchFunction() {
                        @Override
                        public Collection<RowData> vectorSearch(int topK, RowData queryData) {
                            return Collections.emptyList();
                        }
                    });
        }

        @Override
        public DynamicTableSource copy() {
            throw new UnsupportedOperationException("Not implemented.");
        }

        @Override
        public String asSummaryString() {
            return "MockedVectorSearchSource";
        }
    }

    /**
     * Values {@link ScanTableSource} which collects the registered {@link RowData} directly, sleeps
     * {@link #sleepTimeMillis} every {@link #sleepAfterElements} elements.
     */
    private static class TestValuesScanTableSourceWithInternalData implements ScanTableSource {
        private final String dataId;
        private final boolean bounded;
        private final int sleepAfterElements;
        private final long sleepTimeMillis;

        public TestValuesScanTableSourceWithInternalData(
                String dataId, boolean bounded, int sleepAfterElements, long sleepTimeMillis) {
            this.dataId = dataId;
            this.bounded = bounded;
            this.sleepAfterElements = sleepAfterElements;
            this.sleepTimeMillis = sleepTimeMillis;
        }

        @Override
        public ChangelogMode getChangelogMode() {
            return ChangelogMode.insertOnly();
        }

        @Override
        public ScanRuntimeProvider getScanRuntimeProvider(ScanContext runtimeProviderContext) {
            final SourceFunction<RowData> sourceFunction =
                    new FromRowDataSourceFunction(dataId, sleepAfterElements, sleepTimeMillis);
            return SourceFunctionProvider.of(sourceFunction, bounded);
        }

        @Override
        public DynamicTableSource copy() {
            return new TestValuesScanTableSourceWithInternalData(
                    dataId, bounded, sleepAfterElements, sleepTimeMillis);
        }

        @Override
        public String asSummaryString() {
            return "TestValuesWithInternalData";
        }
    }

    private static class TestValuesVectorSearchTableSourceWithoutProjectionPushDown
            extends TestValuesScanTableSourceWithoutProjectionPushDown
            implements VectorSearchTableSource {

        private final boolean isAsync;
        @Nullable private final Integer latency;

        private TestValuesVectorSearchTableSourceWithoutProjectionPushDown(
                DataType producedDataType,
                ChangelogMode changelogMode,
                Boundedness boundedness,
                TerminatingLogic terminating,
                String runtimeSource,
                boolean failingSource,
                Map<Map<String, String>, Collection<Row>> data,
                boolean nestedProjectionSupported,
                @Nullable int[][] projectedPhysicalFields,
                List<ResolvedExpression> filterPredicates,
                Set<String> filterableFields,
                Set<String> dynamicFilteringFields,
                int numElementToSkip,
                long limit,
                List<Map<String, String>> allPartitions,
                Map<String, DataType> readableMetadata,
                @Nullable int[] projectedMetadataFields,
                @Nullable Integer parallelism,
                boolean enableAggregatePushDown,
                boolean isAsync,
                @Nullable Integer latency) {
            super(
                    producedDataType,
                    changelogMode,
                    boundedness,
                    terminating,
                    runtimeSource,
                    failingSource,
                    data,
                    nestedProjectionSupported,
                    projectedPhysicalFields,
                    filterPredicates,
                    filterableFields,
                    dynamicFilteringFields,
                    numElementToSkip,
                    limit,
                    allPartitions,
                    readableMetadata,
                    projectedMetadataFields,
                    parallelism,
                    enableAggregatePushDown);
            this.isAsync = isAsync;
            this.latency = latency;
        }

        @Override
        public VectorSearchRuntimeProvider getSearchRuntimeProvider(VectorSearchContext context) {
            if (context.runtimeConfig()
                    .getOptional(TestValuesTableFactory.ENABLE_VECTOR_SEARCH)
                    .isPresent()) {
                Preconditions.checkArgument(
                        context.runtimeConfig().get(TestValuesTableFactory.ENABLE_VECTOR_SEARCH),
                        String.format(
                                "Require option %s true.",
                                TestValuesTableFactory.ENABLE_VECTOR_SEARCH.key()));
            }
            int[] searchColumns =
                    Arrays.stream(context.getSearchColumns()).mapToInt(k -> k[0]).toArray();
            Collection<Row> rows =
                    data.getOrDefault(Collections.emptyMap(), Collections.emptyList());
            TestValuesRuntimeFunctions.TestValueVectorSearchFunction searchFunction =
                    new TestValuesRuntimeFunctions.TestValueVectorSearchFunction(
                            new ArrayList<>(rows), searchColumns, producedDataType);

            if (isAsync) {
                return new VectorFunctionProvider(
                        new TestValuesRuntimeFunctions.TestValueAsyncVectorSearchFunction(
                                new ArrayList<>(rows), searchColumns, producedDataType, latency),
                        searchFunction);
            } else {
                return VectorSearchFunctionProvider.of(searchFunction);
            }
        }

        @Override
        public DynamicTableSource copy() {
            return new TestValuesVectorSearchTableSourceWithoutProjectionPushDown(
                    producedDataType,
                    changelogMode,
                    boundedness,
                    terminating,
                    runtimeSource,
                    failingSource,
                    data,
                    nestedProjectionSupported,
                    projectedPhysicalFields,
                    filterPredicates,
                    filterableFields,
                    dynamicFilteringFields,
                    numElementToSkip,
                    limit,
                    allPartitions,
                    readableMetadata,
                    projectedMetadataFields,
                    parallelism,
                    enableAggregatePushDown,
                    isAsync,
                    latency);
        }

        private static class VectorFunctionProvider
                implements AsyncVectorSearchFunctionProvider, VectorSearchFunctionProvider {

            private final AsyncVectorSearchFunction asyncFunction;
            private final VectorSearchFunction syncFunction;

            public VectorFunctionProvider(
                    AsyncVectorSearchFunction asyncFunction, VectorSearchFunction syncFunction) {
                this.asyncFunction = asyncFunction;
                this.syncFunction = syncFunction;
            }

            @Override
            public AsyncVectorSearchFunction createAsyncVectorSearchFunction() {
                return asyncFunction;
            }

            @Override
            public VectorSearchFunction createVectorSearchFunction() {
                return syncFunction;
            }
        }
    }

    // --------------------------------------------------------------------------------------------
    // Table sinks
    // --------------------------------------------------------------------------------------------

    /** Values {@link DynamicTableSink} for testing. */
    private static class TestValuesTableSink
            implements DynamicTableSink,
                    SupportsWritingMetadata,
                    SupportsPartitioning,
                    SupportsOverwrite,
                    SupportsBucketing,
                    SupportsTargetColumnWriting {

        private DataType consumedDataType;
        private int[][] targetColumns;
        private int[] primaryKeyIndices;
        private final String tableName;
        private final boolean isInsertOnly;
        private final String runtimeSink;
        private final int expectedNum;
        private final Map<String, DataType> writableMetadata;
        private final Integer parallelism;
        private final ChangelogMode changelogModeEnforced;
        private final int rowtimeIndex;
        private final TableSchema tableSchema;
        private final boolean requireBucketCount;
        private final boolean supportsDeleteByKey;

        private TestValuesTableSink(
                DataType consumedDataType,
                int[] primaryKeyIndices,
                String tableName,
                boolean isInsertOnly,
                String runtimeSink,
                int expectedNum,
                Map<String, DataType> writableMetadata,
                @Nullable Integer parallelism,
                @Nullable ChangelogMode changelogModeEnforced,
                int rowtimeIndex,
                TableSchema tableSchema,
                boolean requireBucketCount,
                boolean supportsDeleteByKey,
                int[][] targetColumns) {
            this.consumedDataType = consumedDataType;
            this.primaryKeyIndices = primaryKeyIndices;
            this.tableName = tableName;
            this.isInsertOnly = isInsertOnly;
            this.runtimeSink = runtimeSink;
            this.expectedNum = expectedNum;
            this.writableMetadata = writableMetadata;
            this.parallelism = parallelism;
            this.changelogModeEnforced = changelogModeEnforced;
            this.rowtimeIndex = rowtimeIndex;
            this.tableSchema = tableSchema;
            this.requireBucketCount = requireBucketCount;
            this.supportsDeleteByKey = supportsDeleteByKey;
            this.targetColumns = targetColumns;
        }

        @Override
        public ChangelogMode getChangelogMode(ChangelogMode requestedMode) {
            final ChangelogMode mode = getMode(requestedMode);
            final ChangelogMode.Builder builder = ChangelogMode.newBuilder();
            mode.getContainedKinds().forEach(builder::addContainedKind);
            builder.keyOnlyDeletes(supportsDeleteByKey);
            return builder.build();
        }

        private ChangelogMode getMode(ChangelogMode requestedMode) {
            // if param [changelogModeEnforced] is passed in, return it directly
            if (changelogModeEnforced != null) {
                return changelogModeEnforced;
            }
            if (isInsertOnly) {
                return ChangelogMode.insertOnly();
            } else {
                if (primaryKeyIndices.length > 0) {
                    // can update on key, ignore UPDATE_BEFORE
                    return ChangelogMode.upsert();
                } else {
                    // don't have key, works in retract mode
                    return requestedMode;
                }
            }
        }

        @Override
        public SinkRuntimeProvider getSinkRuntimeProvider(Context context) {
            DataStructureConverter converter =
                    context.createDataStructureConverter(consumedDataType);
            final Optional<Integer> parallelismOption = Optional.ofNullable(this.parallelism);
            final Boolean isEnforcedInsertOnly =
                    Optional.ofNullable(changelogModeEnforced)
                            .map(changelogMode -> changelogMode.equals(ChangelogMode.insertOnly()))
                            .orElse(false);
            final Boolean isInsertOnly = isEnforcedInsertOnly || this.isInsertOnly;
            if (isInsertOnly) {
                checkArgument(
                        expectedNum == -1,
                        "Appending Sink doesn't support '"
                                + SINK_EXPECTED_MESSAGES_NUM.key()
                                + "' yet.");
                switch (runtimeSink) {
                    case "SinkFunction":
                        return new SinkFunctionProvider() {
                            @Override
                            public Optional<Integer> getParallelism() {
                                return parallelismOption;
                            }

                            @Override
                            public SinkFunction<RowData> createSinkFunction() {
                                return new AppendingSinkFunction(
                                        tableName, consumedDataType, converter, rowtimeIndex);
                            }
                        };
                    case "OutputFormat":
                        return new OutputFormatProvider() {
                            @Override
                            public OutputFormat<RowData> createOutputFormat() {
                                return new AppendingOutputFormat(tableName, converter);
                            }

                            @Override
                            public Optional<Integer> getParallelism() {
                                return parallelismOption;
                            }
                        };
                    case "DataStream":
                        return new DataStreamSinkProvider() {
                            @Override
                            public DataStreamSink<?> consumeDataStream(
                                    ProviderContext providerContext,
                                    DataStream<RowData> dataStream) {
                                DataStreamSink<RowData> sink =
                                        dataStream.addSink(
                                                new AppendingSinkFunction(
                                                        tableName,
                                                        consumedDataType,
                                                        converter,
                                                        rowtimeIndex));
                                providerContext.generateUid("sink-function").ifPresent(sink::uid);
                                return sink;
                            }

                            @Override
                            public Optional<Integer> getParallelism() {
                                return parallelismOption;
                            }
                        };

                    default:
                        throw new IllegalArgumentException(
                                "Unsupported runtime sink class: " + runtimeSink);
                }
            } else {
                // we don't support OutputFormat for updating query in the TestValues connector
                assertThat(runtimeSink.equals("SinkFunction")).isTrue();
                // check the contract that targetColumns should be null for empty array and should
                // only be applied with a non-empty array
                assertThat(this.targetColumns == null || this.targetColumns.length > 0).isTrue();
                SinkFunction<RowData> sinkFunction;
                if (primaryKeyIndices.length > 0) {
                    // TODO FLINK-31301 currently partial-insert composite columns are not supported
                    int[][] targetColumns =
                            this.targetColumns != null ? this.targetColumns : new int[0][];

                    checkArgument(
                            Arrays.stream(targetColumns).allMatch(subArr -> subArr.length <= 1),
                            "partial-insert composite columns are not supported yet!");

                    sinkFunction =
                            new KeyedUpsertingSinkFunction(
                                    tableName,
                                    consumedDataType,
                                    converter,
                                    primaryKeyIndices,
                                    Arrays.stream(targetColumns).mapToInt(a -> a[0]).toArray(),
                                    expectedNum,
                                    tableSchema.getFieldCount());
                } else {
                    checkArgument(
                            expectedNum == -1,
                            "Retracting Sink doesn't support '"
                                    + SINK_EXPECTED_MESSAGES_NUM.key()
                                    + "' yet.");
                    sinkFunction =
                            new RetractingSinkFunction(tableName, consumedDataType, converter);
                }
                return SinkFunctionProvider.of(sinkFunction, this.parallelism);
            }
        }

        @Override
        public DynamicTableSink copy() {
            return new TestValuesTableSink(
                    consumedDataType,
                    primaryKeyIndices,
                    tableName,
                    isInsertOnly,
                    runtimeSink,
                    expectedNum,
                    writableMetadata,
                    parallelism,
                    changelogModeEnforced,
                    rowtimeIndex,
                    tableSchema,
                    requireBucketCount,
                    supportsDeleteByKey,
                    targetColumns);
        }

        @Override
        public String asSummaryString() {
            return "TestValues";
        }

        @Override
        public Map<String, DataType> listWritableMetadata() {
            return writableMetadata;
        }

        @Override
        public void applyWritableMetadata(List<String> metadataKeys, DataType consumedDataType) {
            this.consumedDataType = consumedDataType;
        }

        @Override
        public void applyStaticPartition(Map<String, String> partition) {}

        @Override
        public boolean requiresPartitionGrouping(boolean supportsGrouping) {
            return supportsGrouping;
        }

        @Override
        public void applyOverwrite(boolean overwrite) {}

        public Set<TableDistribution.Kind> listAlgorithms() {
            return new HashSet<>(
                    Arrays.asList(TableDistribution.Kind.UNKNOWN, TableDistribution.Kind.HASH));
        }

        @Override
        public boolean requiresBucketCount() {
            return requireBucketCount;
        }

        @Override
        public boolean applyTargetColumns(int[][] targetColumns) {
            this.targetColumns = targetColumns;
            return true;
        }
    }

    /** A TableSink used for testing the implementation of {@link SinkFunction.Context}. */
    public static class TestSinkContextTableSink implements DynamicTableSink {

        public static final List<Long> ROWTIMES = new ArrayList<>();

        @Override
        public ChangelogMode getChangelogMode(ChangelogMode requestedMode) {
            return ChangelogMode.insertOnly();
        }

        @Override
        public SinkRuntimeProvider getSinkRuntimeProvider(Context context) {
            // clear ROWTIMES first
            synchronized (ROWTIMES) {
                ROWTIMES.clear();
            }
            SinkFunction<RowData> sinkFunction =
                    new SinkFunction<RowData>() {
                        private static final long serialVersionUID = -4871941979714977824L;

                        @Override
                        public void invoke(RowData value, Context context) throws Exception {
                            synchronized (ROWTIMES) {
                                ROWTIMES.add(context.timestamp());
                            }
                        }
                    };
            return SinkFunctionProvider.of(sinkFunction);
        }

        @Override
        public DynamicTableSink copy() {
            return new TestSinkContextTableSink();
        }

        @Override
        public String asSummaryString() {
            return "TestSinkContextTableSink";
        }
    }

    /**
     * A {@link SourceFunction} which collects specific static {@link RowData} without
     * serialization, and sleeps {@link #sleepTimeMillis} every {@link #sleepAfterElements}
     * elements.
     */
    private static class FromRowDataSourceFunction implements SourceFunction<RowData> {
        private final String dataId;
        private final int sleepAfterElements;
        private final long sleepTimeMillis;
        private final AtomicInteger elementCtr = new AtomicInteger(0);

        private volatile boolean isRunning = true;

        public FromRowDataSourceFunction(
                String dataId, int sleepAfterElements, long sleepTimeMillis) {
            this.dataId = dataId;
            this.sleepAfterElements = sleepAfterElements;
            this.sleepTimeMillis = sleepTimeMillis;
        }

        @Override
        public void run(SourceContext<RowData> ctx) throws Exception {
            Collection<RowData> values =
                    registeredRowData.getOrDefault(dataId, Collections.emptyList());
            Iterator<RowData> valueIter = values.iterator();

            while (isRunning && valueIter.hasNext()) {
                ctx.collect(valueIter.next());
                if (elementCtr.incrementAndGet() >= sleepAfterElements && sleepTimeMillis > 0) {
                    try {
                        Thread.sleep(sleepTimeMillis);
                        elementCtr.set(0);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        }

        @Override
        public void cancel() {
            isRunning = false;
        }
    }
}
