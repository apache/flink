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

package org.apache.flink.table.planner.plan.stream.sql;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.streaming.api.lineage.LineageDataset;
import org.apache.flink.streaming.api.lineage.LineageVertex;
import org.apache.flink.streaming.api.lineage.LineageVertexProvider;
import org.apache.flink.streaming.api.lineage.SourceLineageVertex;
import org.apache.flink.streaming.api.operators.StreamMap;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.apache.flink.table.catalog.ContextResolvedTable;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.connector.source.lookup.LookupFunctionProvider;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.LookupFunction;
import org.apache.flink.table.planner.plan.abilities.source.SourceAbilitySpec;
import org.apache.flink.table.planner.plan.nodes.exec.common.CommonExecLookupJoin;
import org.apache.flink.table.planner.plan.schema.FlinkPreparingTableBase;
import org.apache.flink.table.planner.plan.schema.TableSourceTable;
import org.apache.flink.table.planner.plan.stats.FlinkStatistic;
import org.apache.flink.table.planner.utils.TableTestBase;
import org.apache.flink.table.planner.utils.TableTestUtil;
import org.apache.flink.table.types.logical.RowType;

import org.apache.calcite.plan.RelOptTable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import static org.apache.flink.table.planner.plan.stream.sql.LookupJoinLineageGraphTest.assertSingleLookupGraph;
import static org.apache.flink.table.planner.plan.stream.sql.LookupJoinLineageGraphTest.createDimension;
import static org.apache.flink.table.planner.plan.stream.sql.LookupJoinLineageGraphTest.createSink;
import static org.apache.flink.table.planner.plan.stream.sql.LookupJoinLineageGraphTest.insert;
import static org.apache.flink.table.planner.plan.stream.sql.LookupJoinLineageGraphTest.onlyLookup;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Declared and unknown lookup boundedness and the narrow metadata failure boundaries. */
@ResourceLock("lookup-lineage-boundedness-fixture")
public class LookupJoinLineageBoundednessTest extends TableTestBase {
    private static LineageVertex declaration;
    private static Throwable metadataFailure;
    private static RuntimeException businessFailure;
    private static RuntimeException functionFailure;
    private static int metadataCalls;
    private static int providerCalls;
    private static int functionCalls;
    private static int openCalls;
    private static int lookupCalls;

    @BeforeEach
    void reset() {
        declaration = null;
        metadataFailure = null;
        businessFailure = null;
        functionFailure = null;
        metadataCalls = 0;
        providerCalls = 0;
        functionCalls = 0;
        openCalls = 0;
        lookupCalls = 0;
    }

    @Test
    void declarationsSurviveBothPlannerModes() {
        for (boolean batch : new boolean[] {false, true}) {
            for (Boundedness value : Boundedness.values()) {
                reset();
                CountingSourceVertex vertex = new CountingSourceVertex(value, null);
                declaration = vertex;
                assertTranslation(batch, value);
                assertThat(vertex.boundednessCalls).isEqualTo(1);
            }
        }
    }

    @Test
    void nullAndNonSourceDeclarationsRemainLogicalInputsInBothModes() {
        for (boolean batch : new boolean[] {false, true}) {
            for (LineageVertex vertex :
                    new LineageVertex[] {
                        null, new CountingVertex(), new CountingSourceVertex(null, null)
                    }) {
                reset();
                declaration = vertex;
                assertTranslation(
                        batch, batch ? Boundedness.BOUNDED : Boundedness.CONTINUOUS_UNBOUNDED);
                if (vertex instanceof SourceLineageVertex) {
                    assertThat(((CountingSourceVertex) vertex).boundednessCalls).isEqualTo(1);
                }
            }
        }
    }

    @Test
    void runtimeMetadataFailuresKeepTheLogicalInputInBothModes() {
        for (boolean batch : new boolean[] {false, true}) {
            reset();
            metadataFailure = new IllegalStateException("metadata-canary");
            assertTranslation(
                    batch, batch ? Boundedness.BOUNDED : Boundedness.CONTINUOUS_UNBOUNDED);
            reset();
            CountingSourceVertex vertex =
                    new CountingSourceVertex(
                            null, new IllegalArgumentException("boundedness-canary"));
            declaration = vertex;
            assertTranslation(
                    batch, batch ? Boundedness.BOUNDED : Boundedness.CONTINUOUS_UNBOUNDED);
            assertThat(vertex.boundednessCalls).isEqualTo(1);
        }
    }

    @Test
    void unknownValuesSourceUsesNodeModeWithoutOverridingBatchValidation() {
        for (boolean batch : new boolean[] {false, true}) {
            for (boolean ddlBounded : new boolean[] {false, true}) {
                TableTestUtil util = fixture(batch);
                util.getTableEnv()
                        .executeSql(
                                "CREATE TABLE Dim (id INT, label STRING) WITH ('connector'='values', "
                                        + "'bounded'='"
                                        + ddlBounded
                                        + "', 'disable-lookup'='false')");
                if (batch && !ddlBounded) {
                    assertThatThrownBy(
                                    () ->
                                            util.generateTransformations(
                                                    insert("ResultTable", "Dim")))
                            .isInstanceOf(ValidationException.class)
                            .hasMessageContaining("Querying an unbounded table")
                            .hasMessageContaining("in batch mode is not allowed")
                            .hasStackTraceContaining(
                                    "DynamicSourceUtils.validateScanSourceForBatch");
                } else {
                    List<Transformation<?>> roots =
                            util.generateTransformations(insert("ResultTable", "Dim"));
                    assertThat(onlyLookup(roots).getAdditionalLineageSources().get(0).boundedness())
                            .isEqualTo(
                                    batch ? Boundedness.BOUNDED : Boundedness.CONTINUOUS_UNBOUNDED);
                    assertSingleLookupGraph(roots, "Dim");
                }
            }
        }
    }

    @Test
    void metadataErrorAndOriginalBusinessFailurePropagate() {
        AssertionError error = new AssertionError("metadata-error-canary");
        metadataFailure = error;
        TableTestUtil util = fixture(false);
        createCountingDimension(util);
        assertThatThrownBy(() -> util.generateTransformations(insert("ResultTable", "Dim")))
                .satisfies(failure -> assertThat(causedBy(failure, error)).isTrue());
        reset();
        businessFailure = new IllegalStateException("business-canary");
        TableTestUtil second = fixture(false);
        createCountingDimension(second);
        assertThatThrownBy(() -> second.generateTransformations(insert("ResultTable", "Dim")))
                .satisfies(failure -> assertThat(causedBy(failure, businessFailure)).isTrue());
        assertThat(metadataCalls).isZero();
    }

    @Test
    void originalFunctionCreationFailurePropagatesBeforeMetadata() {
        functionFailure = new IllegalArgumentException("function-creation-canary");
        TableTestUtil util = fixture(false);
        createCountingDimension(util);
        assertThatThrownBy(() -> util.generateTransformations(insert("ResultTable", "Dim")))
                .satisfies(failure -> assertThat(causedBy(failure, functionFailure)).isTrue());
        assertThat(functionCalls).isEqualTo(1);
        assertThat(metadataCalls).isZero();
        assertThat(openCalls).isZero();
        assertThat(lookupCalls).isZero();
    }

    @Test
    void missingCrtReturnsTheSameOperatorWithoutReadingTheSource() throws Throwable {
        CountingTable table = boundaryTable();
        table.missingCrt = true;
        CountingTransformation transformation = new CountingTransformation();
        assertThat(attach(table, transformation)).isSameAs(transformation);
        assertThat(table.crtCalls).isEqualTo(1);
        assertThat(table.sourceCalls).isZero();
        assertUntouched(transformation);
        assertThat(metadataCalls).isZero();
        assertNoRuntimeCalls();
    }

    @Test
    void unsupportedCrtFailuresAreNarrowAndDoNotTouchTheOperator() throws Throwable {
        for (RuntimeException failure :
                new RuntimeException[] {
                    new UnsupportedOperationException(),
                    new IllegalArgumentException(),
                    new IllegalStateException()
                }) {
            CountingTable table = boundaryTable();
            table.crtFailure = failure;
            CountingTransformation transformation = new CountingTransformation();
            assertThat(attach(table, transformation)).isSameAs(transformation);
            assertThat(table.crtCalls).isEqualTo(1);
            assertThat(table.sourceCalls).isZero();
            assertUntouched(transformation);
        }
        CountingTable table = boundaryTable();
        NullPointerException failure = new NullPointerException("unexpected-crt-canary");
        table.crtFailure = failure;
        CountingTransformation transformation = new CountingTransformation();
        assertThatThrownBy(() -> attach(table, transformation)).isSameAs(failure);
        assertUntouched(transformation);
        assertThat(table.sourceCalls).isZero();
        AssertionError error = new AssertionError("crt-error-canary");
        table.crtFailure = error;
        assertThatThrownBy(() -> attach(table, transformation)).isSameAs(error);
        assertUntouched(transformation);
        assertThat(table.sourceCalls).isZero();
        assertThat(metadataCalls).isZero();
        assertNoRuntimeCalls();
    }

    @Test
    void unsupportedTableOrTransformationReturnsOriginalObject() throws Throwable {
        CountingTable table = boundaryTable();
        FlinkPreparingTableBase legacy =
                new FlinkPreparingTableBase(
                        null,
                        table.getRowType(),
                        Collections.singletonList("legacy"),
                        FlinkStatistic.UNKNOWN()) {};
        CountingTransformation oneInput = new CountingTransformation();
        assertThat(attach(legacy, oneInput)).isSameAs(oneInput);
        assertUntouched(oneInput);
        BoundaryInput unsupported = new BoundaryInput();
        assertThat(attach(table, unsupported)).isSameAs(unsupported);
        assertThat(table.crtCalls).isZero();
        assertThat(table.sourceCalls).isZero();
        assertThat(unsupported.predecessorCalls).isZero();
        assertThat(unsupported.inputCalls).isZero();
        assertThat(metadataCalls).isZero();
        assertNoRuntimeCalls();
    }

    @Test
    void passiveReadCallsOnlyTheExistingSourceAndVertexOnce() throws Throwable {
        CountingTable table = boundaryTable();
        CountingSourceVertex vertex = new CountingSourceVertex(Boundedness.BOUNDED, null);
        declaration = vertex;
        CountingTransformation transformation = new CountingTransformation();
        assertThat(attach(table, transformation)).isSameAs(transformation);
        assertThat(table.crtCalls).isEqualTo(1);
        assertThat(table.sourceCalls).isEqualTo(1);
        assertThat(metadataCalls).isEqualTo(1);
        assertThat(vertex.boundednessCalls).isEqualTo(1);
        assertThat(vertex.datasetCalls).isEqualTo(1);
        assertNoRuntimeCalls();
        assertPhysicalState(transformation);
        assertThat(transformation.metadataWrites).isEqualTo(1);
        assertThat(transformation.getAdditionalLineageSources()).hasSize(1);
        assertThat(transformation.getAdditionalLineageSources().get(0).boundedness())
                .isEqualTo(Boundedness.BOUNDED);
    }

    private CountingTable boundaryTable() {
        TableTestUtil util = fixture(false);
        createDimension(util, "Dim", false);
        ContextResolvedTable crt =
                ((TableEnvironmentImpl) util.getTableEnv())
                        .getCatalogManager()
                        .getTable(ObjectIdentifier.of("default_catalog", "default_database", "Dim"))
                        .get();
        return new CountingTable(util, crt, new DeclaringLookupSource());
    }

    private static void assertNoRuntimeCalls() {
        assertThat(providerCalls).isZero();
        assertThat(functionCalls).isZero();
        assertThat(openCalls).isZero();
        assertThat(lookupCalls).isZero();
    }

    private static void assertUntouched(CountingTransformation transformation) {
        assertThat(transformation.metadataWrites).isZero();
        assertThat(transformation.getAdditionalLineageSources())
                .isSameAs(transformation.originalSources);
        assertPhysicalState(transformation);
    }

    private static void assertPhysicalState(CountingTransformation transformation) {
        assertThat(transformation.getOperatorFactory()).isSameAs(transformation.originalFactory);
        assertThat(transformation.getInputs()).containsExactly(transformation.originalInput);
        assertThat(transformation.getStateKeySelector())
                .isSameAs(transformation.originalKeySelector);
        assertThat(transformation.getStateKeyType()).isSameAs(transformation.originalKeyType);
        assertThat(transformation.getParallelism()).isEqualTo(1);
        assertThat(transformation.getUid()).isEqualTo("boundary-uid");
        assertThat(transformation.originalInput.inputCalls).isZero();
        assertThat(transformation.originalInput.predecessorCalls).isZero();
    }

    private void assertTranslation(boolean batch, Boundedness expected) {
        TableTestUtil util = fixture(batch);
        createCountingDimension(util);
        List<Transformation<?>> roots = util.generateTransformations(insert("ResultTable", "Dim"));
        assertThat(onlyLookup(roots).getAdditionalLineageSources().get(0).boundedness())
                .isEqualTo(expected);
        assertThat(metadataCalls).isEqualTo(1);
        assertThat(providerCalls).isPositive();
        assertThat(functionCalls).isEqualTo(1);
        assertThat(openCalls).isZero();
        assertThat(lookupCalls).isZero();
        assertSingleLookupGraph(roots, "Dim");
    }

    private TableTestUtil fixture(boolean batch) {
        TableTestUtil util =
                batch
                        ? batchTestUtil(TableConfig.getDefault())
                        : streamTestUtil(TableConfig.getDefault());
        util.getTableEnv()
                .executeSql(
                        "CREATE TABLE FactTable (id INT, pt AS PROCTIME()) "
                                + "WITH ('connector'='values', 'bounded'='"
                                + batch
                                + "')");
        createSink(util, "ResultTable", false);
        return util;
    }

    private static void createCountingDimension(TableTestUtil util) {
        util.getTableEnv()
                .executeSql(
                        "CREATE TABLE Dim (id INT, label STRING) "
                                + "WITH ('connector'='values', 'table-source-class'='"
                                + DeclaringLookupSource.class.getName()
                                + "')");
    }

    private static boolean causedBy(Throwable failure, Throwable expected) {
        for (Throwable current = failure; current != null; current = current.getCause()) {
            if (current == expected) {
                return true;
            }
        }
        return false;
    }

    private static Object attach(RelOptTable table, Transformation<?> transformation)
            throws Throwable {
        Method method =
                CommonExecLookupJoin.class.getDeclaredMethod(
                        "attachLookupLineage",
                        RelOptTable.class,
                        Transformation.class,
                        Object.class,
                        Boundedness.class);
        method.setAccessible(true);
        try {
            return method.invoke(
                    null, table, transformation, null, Boundedness.CONTINUOUS_UNBOUNDED);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    /** Real source vertex with independently counted metadata accessors. */
    private static class CountingSourceVertex extends CountingVertex
            implements SourceLineageVertex {
        private final Boundedness value;
        private final Throwable failure;
        private int boundednessCalls;

        private CountingSourceVertex(Boundedness value, Throwable failure) {
            this.value = value;
            this.failure = failure;
        }

        @Override
        public Boundedness boundedness() {
            boundednessCalls++;
            rethrow(failure);
            return value;
        }
    }

    private static class CountingVertex implements LineageVertex {
        protected int datasetCalls;

        @Override
        public List<LineageDataset> datasets() {
            datasetCalls++;
            return Collections.emptyList();
        }
    }

    /** Super construction uses a real CRT; only the metadata access is varied by each case. */
    private static class CountingTable extends TableSourceTable {
        private boolean missingCrt;
        private Throwable crtFailure;
        private int crtCalls;
        private int sourceCalls;

        private CountingTable(
                TableTestUtil util, ContextResolvedTable crt, DynamicTableSource source) {
            super(
                    null,
                    util.getPlanner()
                            .getTypeFactory()
                            .buildRelNodeRowType(
                                    (RowType)
                                            crt.getResolvedSchema()
                                                    .toPhysicalRowDataType()
                                                    .getLogicalType()),
                    FlinkStatistic.UNKNOWN(),
                    source,
                    true,
                    crt,
                    util.getPlanner().getFlinkContext(),
                    util.getPlanner().getTypeFactory(),
                    new SourceAbilitySpec[0]);
            crtCalls = 0;
            sourceCalls = 0;
        }

        @Override
        public ContextResolvedTable contextResolvedTable() {
            crtCalls++;
            rethrow(crtFailure);
            return missingCrt ? null : super.contextResolvedTable();
        }

        @Override
        public DynamicTableSource tableSource() {
            sourceCalls++;
            return super.tableSource();
        }
    }

    /** Real one-input operator with a counted metadata setter and pre-existing state/metadata. */
    private static class CountingTransformation extends OneInputTransformation<RowData, RowData> {
        private final BoundaryInput originalInput;
        private final Object originalFactory;
        private final Object originalKeySelector;
        private final Object originalKeyType;
        private final List<SourceLineageVertex> originalSources;
        private int metadataWrites;

        private CountingTransformation() {
            this(new BoundaryInput());
        }

        private CountingTransformation(BoundaryInput input) {
            super(
                    input,
                    "boundary-lookup",
                    new StreamMap<RowData, RowData>(value -> value),
                    TypeInformation.of(RowData.class),
                    1);
            originalInput = input;
            originalFactory = getOperatorFactory();
            setStateKeySelector(value -> value.getInt(0));
            setStateKeyType(TypeInformation.of(Integer.class));
            originalKeySelector = getStateKeySelector();
            originalKeyType = getStateKeyType();
            setUid("boundary-uid");
            super.setAdditionalLineageSources(
                    Collections.singletonList(
                            new CountingSourceVertex(Boundedness.CONTINUOUS_UNBOUNDED, null)));
            originalSources = getAdditionalLineageSources();
        }

        @Override
        public void setAdditionalLineageSources(List<SourceLineageVertex> sources) {
            metadataWrites++;
            super.setAdditionalLineageSources(sources);
        }
    }

    private static class BoundaryInput extends Transformation<RowData> {
        private int inputCalls;
        private int predecessorCalls;

        private BoundaryInput() {
            super("boundary-input", TypeInformation.of(RowData.class), 1);
        }

        @Override
        public List<Transformation<?>> getInputs() {
            inputCalls++;
            return Collections.emptyList();
        }

        @Override
        protected List<Transformation<?>> getTransitivePredecessorsInternal() {
            predecessorCalls++;
            return Collections.singletonList(this);
        }
    }

    private static void rethrow(Throwable failure) {
        if (failure instanceof RuntimeException) {
            throw (RuntimeException) failure;
        }
        if (failure instanceof Error) {
            throw (Error) failure;
        }
    }

    /** Loaded by the values factory; the already-created source supplies passive metadata. */
    public static class DeclaringLookupSource implements LookupTableSource, LineageVertexProvider {
        @Override
        public LookupRuntimeProvider getLookupRuntimeProvider(LookupContext context) {
            providerCalls++;
            if (businessFailure != null) {
                throw businessFailure;
            }
            return (LookupFunctionProvider)
                    () -> {
                        functionCalls++;
                        if (functionFailure != null) {
                            throw functionFailure;
                        }
                        return new CountingLookupFunction();
                    };
        }

        @Override
        public LineageVertex getLineageVertex() {
            metadataCalls++;
            if (metadataFailure instanceof Error) {
                throw (Error) metadataFailure;
            }
            if (metadataFailure instanceof RuntimeException) {
                throw (RuntimeException) metadataFailure;
            }
            return declaration;
        }

        @Override
        public DynamicTableSource copy() {
            return new DeclaringLookupSource();
        }

        @Override
        public String asSummaryString() {
            return "declaring-lookup";
        }
    }

    /** Counts construction separately from execution, which translation must never trigger. */
    public static class CountingLookupFunction extends LookupFunction {
        @Override
        public void open(FunctionContext context) {
            openCalls++;
        }

        @Override
        public Collection<RowData> lookup(RowData keyRow) {
            lookupCalls++;
            return Collections.emptyList();
        }
    }
}
