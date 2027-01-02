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

package org.apache.flink.table.planner.plan.utils;

import org.apache.flink.api.common.io.GenericInputFormat;
import org.apache.flink.api.common.io.InputFormat;
import org.apache.flink.streaming.api.lineage.LineageVertex;
import org.apache.flink.streaming.api.lineage.LineageVertexProvider;
import org.apache.flink.streaming.util.retryable.RetryPredicates;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.ContextResolvedTable;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.InputFormatProvider;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.lookup.AsyncLookupFunctionProvider;
import org.apache.flink.table.connector.source.lookup.FullCachingLookupProvider;
import org.apache.flink.table.connector.source.lookup.LookupFunctionProvider;
import org.apache.flink.table.connector.source.lookup.PartialCachingAsyncLookupProvider;
import org.apache.flink.table.connector.source.lookup.PartialCachingLookupProvider;
import org.apache.flink.table.connector.source.lookup.cache.DefaultLookupCache;
import org.apache.flink.table.connector.source.lookup.cache.LookupCache;
import org.apache.flink.table.connector.source.lookup.cache.trigger.CacheReloadTrigger;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.AsyncLookupFunction;
import org.apache.flink.table.functions.AsyncTableFunction;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.LookupFunction;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.table.functions.UserDefinedFunction;
import org.apache.flink.table.legacy.connector.source.AsyncTableFunctionProvider;
import org.apache.flink.table.legacy.connector.source.TableFunctionProvider;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.calcite.FlinkTypeSystem;
import org.apache.flink.table.planner.plan.abilities.source.SourceAbilitySpec;
import org.apache.flink.table.planner.plan.schema.TableSourceTable;
import org.apache.flink.table.planner.plan.stats.FlinkStatistic;
import org.apache.flink.table.planner.plan.utils.LookupJoinUtil.LookupFunctionResult;
import org.apache.flink.table.runtime.functions.table.lookup.CachingAsyncLookupFunction;
import org.apache.flink.table.runtime.functions.table.lookup.CachingLookupFunction;
import org.apache.flink.table.runtime.functions.table.lookup.fullcache.LookupFullCache;
import org.apache.flink.table.runtime.functions.table.lookup.fullcache.inputformat.InputFormatCacheLoader;
import org.apache.flink.table.runtime.operators.join.lookup.ResultRetryStrategy;
import org.apache.flink.table.runtime.operators.join.lookup.RetryableAsyncLookupFunctionDelegator;
import org.apache.flink.table.runtime.operators.join.lookup.RetryableLookupFunctionDelegator;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import static org.apache.flink.table.runtime.operators.join.lookup.ResultRetryStrategy.NO_RETRY_STRATEGY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Construction regressions for the wrapped/raw function split (M03/M07). */
class LookupJoinUtilTest {

    private static final ClassLoader CLASS_LOADER = LookupJoinUtilTest.class.getClassLoader();
    private static final FlinkTypeFactory TYPE_FACTORY =
            new FlinkTypeFactory(CLASS_LOADER, FlinkTypeSystem.INSTANCE);
    private static final ResultRetryStrategy RETRY =
            ResultRetryStrategy.fixedDelayRetry(3, 1, RetryPredicates.EMPTY_RESULT_PREDICATE);
    // Deliberately unordered: the provider must still receive sorted, top-level lookup keys.
    private static final List<Integer> LOOKUP_KEYS = Arrays.asList(1, 0);

    @ParameterizedTest(name = "async={0}, partial={1}, retry={2}, oldApi={3}")
    @MethodSource("partialAndUncachedCases")
    void testWrappedAndRawFunctionConstruction(
            boolean async, boolean partial, RetryMode retry, boolean oldApi) {
        final Fixture fixture = new Fixture(async, partial ? CacheMode.PARTIAL : CacheMode.NONE);
        final UserDefinedFunction wrapped = construct(fixture, retry, oldApi);
        assertWrapping(wrapped, fixture, retry);
        assertThat(fixture.events).containsExactlyElementsOf(fixture.successfulEvents());
        assertThat(fixture.created).hasSize(1);
        assertThat(fixture.sourceLineageCalls).isZero();
        assertThat(fixture.functionLineageCalls).isZero();
    }

    @ParameterizedTest(name = "nullRaw={0}, retry={1}, oldApi={2}")
    @MethodSource("fullCacheCases")
    void testFullCacheKeepsNullRawAndBuildsCacheBeforeFunction(
            boolean nullRaw, RetryMode retry, boolean oldApi) {
        final Fixture fixture = new Fixture(false, CacheMode.FULL);
        fixture.nullRaw = nullRaw;
        final UserDefinedFunction wrapped = construct(fixture, retry, oldApi);

        assertThat(wrapped).isExactlyInstanceOf(CachingLookupFunction.class);
        final LookupCache cache = ((CachingLookupFunction) wrapped).getCache();
        assertThat(cache).isExactlyInstanceOf(LookupFullCache.class);
        assertThat(cache).extracting("reloadTrigger").isSameAs(fixture.trigger);
        assertThat(cache).extracting("cacheLoader").isInstanceOf(InputFormatCacheLoader.class);
        assertThat(cache)
                .extracting("cacheLoader")
                .extracting("initialInputFormat")
                .isSameAs(fixture.inputFormat);
        // Full cache never gets a retry delegator, even with an explicit retry strategy.
        assertThat(wrapped).extracting("delegate").isSameAs(fixture.raw);
        assertThat(fixture.created).hasSize(1);
        assertThat(fixture.events).containsExactlyElementsOf(fixture.successfulEvents());
        assertThat(fixture.sourceLineageCalls).isZero();
        assertThat(fixture.functionLineageCalls).isZero();
    }

    @ParameterizedTest(name = "async={0}, cache={1}, failure={2}, oldApi={3}")
    @MethodSource("failureCases")
    void testBusinessConstructionFailureIsPropagatedWithoutLineageProbe(
            boolean async, CacheMode cache, String failureAt, boolean oldApi) {
        final Fixture fixture = new Fixture(async, cache);
        fixture.failureAt = failureAt;

        assertThatThrownBy(() -> construct(fixture, RetryMode.ON, oldApi))
                .isSameAs(fixture.failure)
                .hasCauseReference(fixture.failure.getCause());
        final List<String> expected = fixture.successfulEvents();
        assertThat(fixture.events)
                .containsExactlyElementsOf(expected.subList(0, expected.indexOf(failureAt) + 1));
        // A failed create was attempted once; earlier cache/provider failures must not create at
        // all.
        assertThat(fixture.created).isEmpty();
        assertThat(fixture.sourceLineageCalls).isZero();
        assertThat(fixture.functionLineageCalls).isZero();
    }

    @ParameterizedTest(name = "async={0}, retry={1}, oldApi={2}")
    @MethodSource("tableFunctionCases")
    void testTableFunctionProviderKeepsRawIdentity(boolean async, RetryMode retry, boolean oldApi) {
        final Fixture fixture = new Fixture(async, CacheMode.NONE);
        fixture.tableFunction = true;

        final UserDefinedFunction wrapped = construct(fixture, retry, oldApi);
        assertThat(wrapped).isSameAs(fixture.raw);
        assertThat(fixture.created).containsExactly(wrapped);
        assertThat(fixture.events).containsExactly("provider", fixture.createEvent());
        assertThat(fixture.sourceLineageCalls).isZero();
        assertThat(fixture.functionLineageCalls).isZero();
    }

    private static Stream<Arguments> partialAndUncachedCases() {
        final List<Arguments> cases = new ArrayList<>();
        for (boolean async : new boolean[] {false, true}) {
            for (boolean partial : new boolean[] {false, true}) {
                for (RetryMode retry : RetryMode.values()) {
                    for (boolean oldApi : new boolean[] {false, true}) {
                        cases.add(Arguments.of(async, partial, retry, oldApi));
                    }
                }
            }
        }
        return cases.stream();
    }

    private static Stream<Arguments> fullCacheCases() {
        final List<Arguments> cases = new ArrayList<>();
        for (boolean nullRaw : new boolean[] {false, true}) {
            for (RetryMode retry : RetryMode.values()) {
                for (boolean oldApi : new boolean[] {false, true}) {
                    cases.add(Arguments.of(nullRaw, retry, oldApi));
                }
            }
        }
        return cases.stream();
    }

    private static Stream<Arguments> failureCases() {
        final List<Arguments> cases = new ArrayList<>();
        for (boolean async : new boolean[] {false, true}) {
            for (CacheMode cache : CacheMode.values()) {
                if (async && cache == CacheMode.FULL) {
                    continue;
                }
                final Fixture fixture = new Fixture(async, cache);
                for (String event : fixture.successfulEvents()) {
                    for (boolean oldApi : new boolean[] {false, true}) {
                        cases.add(Arguments.of(async, cache, event, oldApi));
                    }
                }
            }
        }
        return cases.stream();
    }

    private static Stream<Arguments> tableFunctionCases() {
        final List<Arguments> cases = new ArrayList<>();
        for (boolean async : new boolean[] {false, true}) {
            for (RetryMode retry : RetryMode.values()) {
                for (boolean oldApi : new boolean[] {false, true}) {
                    cases.add(Arguments.of(async, retry, oldApi));
                }
            }
        }
        return cases.stream();
    }

    private static UserDefinedFunction construct(Fixture fixture, RetryMode retry, boolean oldApi) {
        final TableSourceTable table = table(fixture);
        if (oldApi) {
            return LookupJoinUtil.getLookupFunction(
                    table, LOOKUP_KEYS, CLASS_LOADER, fixture.async, retry.strategy(), true);
        }
        final LookupFunctionResult result =
                LookupJoinUtil.getLookupFunctionWithLineage(
                        table, LOOKUP_KEYS, CLASS_LOADER, fixture.async, retry.strategy(), true);
        assertThat(result.getRawFunction()).isSameAs(fixture.raw);
        final UserDefinedFunction wrapped = result.getFunction();
        // Accessing either result field repeatedly must neither reconstruct nor inspect metadata.
        assertThat(result.getFunction()).isSameAs(wrapped);
        assertThat(result.getRawFunction()).isSameAs(fixture.raw);
        return wrapped;
    }

    private static void assertWrapping(
            UserDefinedFunction wrapped, Fixture fixture, RetryMode retry) {
        UserDefinedFunction delegate = wrapped;
        if (fixture.cacheMode == CacheMode.PARTIAL) {
            if (fixture.async) {
                assertThat(wrapped).isExactlyInstanceOf(CachingAsyncLookupFunction.class);
                assertThat(((CachingAsyncLookupFunction) wrapped).getCache())
                        .isSameAs(fixture.cache);
                delegate = ((CachingAsyncLookupFunction) wrapped).getDelegate();
            } else {
                assertThat(wrapped).isExactlyInstanceOf(CachingLookupFunction.class);
                assertThat(((CachingLookupFunction) wrapped).getCache()).isSameAs(fixture.cache);
                // Test-only field inspection checks nesting without adding production wrapper APIs.
                assertThat(wrapped)
                        .extracting("delegate")
                        .satisfies(inner -> assertRetryWrapper(inner, fixture, retry));
                return;
            }
        }
        assertRetryWrapper(delegate, fixture, retry);
    }

    private static void assertRetryWrapper(Object function, Fixture fixture, RetryMode retry) {
        if (retry == RetryMode.ON) {
            assertThat(function)
                    .isExactlyInstanceOf(
                            fixture.async
                                    ? RetryableAsyncLookupFunctionDelegator.class
                                    : RetryableLookupFunctionDelegator.class)
                    .extracting("userLookupFunction")
                    .isSameAs(fixture.raw);
            assertThat(function).extracting("retryStrategy").isSameAs(RETRY);
        } else {
            assertThat(function).isSameAs(fixture.raw);
        }
    }

    private static TableSourceTable table(Fixture fixture) {
        final ResolvedSchema schema =
                ResolvedSchema.physical(
                        new String[] {"id", "label"},
                        new DataType[] {DataTypes.INT(), DataTypes.STRING()});
        final CatalogTable catalogTable =
                CatalogTable.newBuilder()
                        .schema(Schema.newBuilder().fromResolvedSchema(schema).build())
                        .options(Collections.emptyMap())
                        .build();
        return new TableSourceTable(
                null,
                TYPE_FACTORY.buildRelNodeRowType(
                        (RowType) schema.toPhysicalRowDataType().getLogicalType()),
                FlinkStatistic.UNKNOWN(),
                new RecordingSource(fixture),
                true,
                ContextResolvedTable.temporary(
                        ObjectIdentifier.of("cat", "db", "Dim"),
                        new ResolvedCatalogTable(catalogTable, schema)),
                null,
                TYPE_FACTORY,
                new SourceAbilitySpec[0]);
    }

    private enum CacheMode {
        NONE,
        PARTIAL,
        FULL
    }

    private enum RetryMode {
        OFF,
        NULL,
        ON;

        @Nullable
        private ResultRetryStrategy strategy() {
            switch (this) {
                case OFF:
                    return NO_RETRY_STRATEGY;
                case NULL:
                    return null;
                default:
                    return RETRY;
            }
        }
    }

    private static final class Fixture {
        private final boolean async;
        private final CacheMode cacheMode;
        private final List<String> events = new ArrayList<>();
        private final List<UserDefinedFunction> created = new ArrayList<>();
        private final LookupCache cache = DefaultLookupCache.newBuilder().maximumSize(16).build();
        private final EmptyInputFormat inputFormat = new EmptyInputFormat();
        private final CacheReloadTrigger trigger = new UnopenedReloadTrigger();
        private final RuntimeException failure =
                new IllegalStateException(
                        "business construction failed", new IllegalArgumentException("root cause"));
        @Nullable private String failureAt;
        @Nullable private UserDefinedFunction raw;
        private boolean nullRaw;
        private boolean tableFunction;
        private int sourceLineageCalls;
        private int functionLineageCalls;

        private Fixture(boolean async, CacheMode cacheMode) {
            this.async = async;
            this.cacheMode = cacheMode;
        }

        private void record(String event) {
            events.add(event);
            if (event.equals(failureAt)) {
                throw failure;
            }
        }

        private String createEvent() {
            if (tableFunction) {
                return async ? "createAsyncTableFunction" : "createTableFunction";
            }
            return async ? "createAsyncLookupFunction" : "createLookupFunction";
        }

        private List<String> successfulEvents() {
            final List<String> expected = new ArrayList<>();
            expected.add("provider");
            if (cacheMode == CacheMode.PARTIAL) {
                expected.add("cache");
            } else if (cacheMode == CacheMode.FULL) {
                expected.addAll(
                        Arrays.asList("scanProvider", "isBounded", "inputFormat", "reloadTrigger"));
            }
            expected.add(createEvent());
            return expected;
        }

        @Nullable
        private LookupFunction createSync() {
            record(createEvent());
            final LookupFunction function = nullRaw ? null : new RecordingLookupFunction(this);
            raw = function;
            created.add(function);
            return function;
        }

        private AsyncLookupFunction createAsync() {
            record(createEvent());
            final AsyncLookupFunction function = new RecordingAsyncLookupFunction(this);
            raw = function;
            created.add(function);
            return function;
        }

        private LookupCache getCache() {
            record("cache");
            return cache;
        }

        private LookupTableSource.LookupRuntimeProvider provider() {
            if (tableFunction) {
                if (async) {
                    return (AsyncTableFunctionProvider<RowData>)
                            () -> {
                                record(createEvent());
                                final RecordingAsyncTableFunction function =
                                        new RecordingAsyncTableFunction(this);
                                raw = function;
                                created.add(function);
                                return function;
                            };
                }
                return (TableFunctionProvider<RowData>)
                        () -> {
                            record(createEvent());
                            final RecordingTableFunction function =
                                    new RecordingTableFunction(this);
                            raw = function;
                            created.add(function);
                            return function;
                        };
            }
            if (async) {
                if (cacheMode == CacheMode.PARTIAL) {
                    return new PartialCachingAsyncLookupProvider() {
                        @Override
                        public LookupCache getCache() {
                            return Fixture.this.getCache();
                        }

                        @Override
                        public AsyncLookupFunction createAsyncLookupFunction() {
                            return createAsync();
                        }
                    };
                }
                return (AsyncLookupFunctionProvider) this::createAsync;
            }
            if (cacheMode == CacheMode.PARTIAL) {
                return new PartialCachingLookupProvider() {
                    @Override
                    public LookupCache getCache() {
                        return Fixture.this.getCache();
                    }

                    @Override
                    public LookupFunction createLookupFunction() {
                        return createSync();
                    }
                };
            }
            if (cacheMode == CacheMode.FULL) {
                return new FullCachingLookupProvider() {
                    @Override
                    public ScanTableSource.ScanRuntimeProvider getScanRuntimeProvider() {
                        record("scanProvider");
                        return new InputFormatProvider() {
                            @Override
                            public boolean isBounded() {
                                record("isBounded");
                                return true;
                            }

                            @Override
                            public InputFormat<RowData, ?> createInputFormat() {
                                record("inputFormat");
                                return inputFormat;
                            }
                        };
                    }

                    @Override
                    public CacheReloadTrigger getCacheReloadTrigger() {
                        record("reloadTrigger");
                        return trigger;
                    }

                    @Override
                    public LookupFunction createLookupFunction() {
                        return createSync();
                    }
                };
            }
            return (LookupFunctionProvider) this::createSync;
        }

        private LineageVertex unexpectedFunctionLineage() {
            functionLineageCalls++;
            throw new AssertionError("Function construction must not read raw lineage");
        }
    }

    private static final class RecordingSource implements LookupTableSource, LineageVertexProvider {
        private final Fixture fixture;

        private RecordingSource(Fixture fixture) {
            this.fixture = fixture;
        }

        @Override
        public LookupRuntimeProvider getLookupRuntimeProvider(LookupContext context) {
            fixture.record("provider");
            assertThat(context.getKeys()).isDeepEqualTo(new int[][] {{0}, {1}});
            return fixture.provider();
        }

        @Override
        public DynamicTableSource copy() {
            throw new AssertionError("Function construction must not copy the source");
        }

        @Override
        public String asSummaryString() {
            return "recording-lookup-source";
        }

        @Override
        public LineageVertex getLineageVertex() {
            fixture.sourceLineageCalls++;
            throw new AssertionError("Function construction must not read source lineage");
        }
    }

    private static final class RecordingLookupFunction extends LookupFunction
            implements LineageVertexProvider {
        private final Fixture fixture;

        private RecordingLookupFunction(Fixture fixture) {
            this.fixture = fixture;
        }

        @Override
        public Collection<RowData> lookup(RowData keyRow) {
            throw new AssertionError("Construction must not execute the function");
        }

        @Override
        public void open(FunctionContext context) {
            throw new AssertionError("Construction must not open the function");
        }

        @Override
        public void close() {
            throw new AssertionError("Construction must not close the function");
        }

        @Override
        public LineageVertex getLineageVertex() {
            return fixture.unexpectedFunctionLineage();
        }
    }

    private static final class RecordingAsyncLookupFunction extends AsyncLookupFunction
            implements LineageVertexProvider {
        private final Fixture fixture;

        private RecordingAsyncLookupFunction(Fixture fixture) {
            this.fixture = fixture;
        }

        @Override
        public CompletableFuture<Collection<RowData>> asyncLookup(RowData keyRow) {
            throw new AssertionError("Construction must not execute the function");
        }

        @Override
        public void open(FunctionContext context) {
            throw new AssertionError("Construction must not open the function");
        }

        @Override
        public void close() {
            throw new AssertionError("Construction must not close the function");
        }

        @Override
        public LineageVertex getLineageVertex() {
            return fixture.unexpectedFunctionLineage();
        }
    }

    private static final class RecordingTableFunction extends TableFunction<RowData>
            implements LineageVertexProvider {
        private final Fixture fixture;

        private RecordingTableFunction(Fixture fixture) {
            this.fixture = fixture;
        }

        @Override
        public LineageVertex getLineageVertex() {
            return fixture.unexpectedFunctionLineage();
        }
    }

    private static final class RecordingAsyncTableFunction extends AsyncTableFunction<RowData>
            implements LineageVertexProvider {
        private final Fixture fixture;

        private RecordingAsyncTableFunction(Fixture fixture) {
            this.fixture = fixture;
        }

        @Override
        public LineageVertex getLineageVertex() {
            return fixture.unexpectedFunctionLineage();
        }
    }

    private static final class EmptyInputFormat extends GenericInputFormat<RowData> {
        @Override
        public boolean reachedEnd() {
            throw new AssertionError("Construction must not scan input");
        }

        @Override
        public RowData nextRecord(RowData reuse) {
            throw new AssertionError("Construction must not scan input");
        }
    }

    private static final class UnopenedReloadTrigger implements CacheReloadTrigger {
        @Override
        public void open(Context context) {
            throw new AssertionError("Construction must not start cache reload");
        }

        @Override
        public void close() {
            throw new AssertionError("Construction must not close cache reload");
        }
    }
}
