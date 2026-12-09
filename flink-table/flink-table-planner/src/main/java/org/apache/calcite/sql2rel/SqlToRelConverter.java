/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.calcite.sql2rel;

import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.planner.calcite.FlinkSqlCallBinding;
import org.apache.flink.table.planner.calcite.TimestampSchemaVersion;
import org.apache.flink.table.planner.hint.ClearQueryHintsWithInvalidPropagationShuttle;
import org.apache.flink.table.planner.hint.FlinkHints;
import org.apache.flink.table.planner.plan.FlinkCalciteCatalogSnapshotReader;
import org.apache.flink.table.planner.plan.utils.FlinkRelOptUtil;
import org.apache.flink.table.planner.utils.ShortcutUtils;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import org.apache.calcite.avatica.util.Spaces;
import org.apache.calcite.config.NullCollation;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Ord;
import org.apache.calcite.linq4j.tree.TableExpressionFactory;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.RelOptSchema;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.plan.ViewExpanders;
import org.apache.calcite.prepare.Prepare;
import org.apache.calcite.prepare.RelOptTableImpl;
import org.apache.calcite.rel.BiRel;
import org.apache.calcite.rel.RelCollation;
import org.apache.calcite.rel.RelCollationTraitDef;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelHomogeneousShuttle;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.rel.RelShuttleImpl;
import org.apache.calcite.rel.SingleRel;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.Collect;
import org.apache.calcite.rel.core.CorrelationId;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.RelFactories;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.TableModify;
import org.apache.calcite.rel.hint.HintStrategyTable;
import org.apache.calcite.rel.hint.Hintable;
import org.apache.calcite.rel.hint.RelHint;
import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.rel.logical.LogicalCorrelate;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalIntersect;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalMatch;
import org.apache.calcite.rel.logical.LogicalMinus;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rel.logical.LogicalTableFunctionScan;
import org.apache.calcite.rel.logical.LogicalTableModify;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rel.metadata.RelColumnMapping;
import org.apache.calcite.rel.metadata.RelMdUtil;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rel.stream.Delta;
import org.apache.calcite.rel.stream.LogicalDelta;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexCorrelVariable;
import org.apache.calcite.rex.RexDynamicParam;
import org.apache.calcite.rex.RexFieldAccess;
import org.apache.calcite.rex.RexFieldCollation;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLambdaRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexPatternFieldRef;
import org.apache.calcite.rex.RexRangeRef;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSimplify;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.rex.RexWindowBound;
import org.apache.calcite.rex.RexWindowBounds;
import org.apache.calcite.rex.RexWindowExclusion;
import org.apache.calcite.runtime.PairList;
import org.apache.calcite.schema.ColumnStrategy;
import org.apache.calcite.schema.ModifiableTable;
import org.apache.calcite.schema.ModifiableView;
import org.apache.calcite.schema.SchemaVersion;
import org.apache.calcite.schema.Schemas;
import org.apache.calcite.schema.Table;
import org.apache.calcite.schema.TranslatableTable;
import org.apache.calcite.schema.Wrapper;
import org.apache.calcite.sql.JoinConditionType;
import org.apache.calcite.sql.JoinType;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.SqlAsofJoin;
import org.apache.calcite.sql.SqlBasicCall;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlCallBinding;
import org.apache.calcite.sql.SqlDataTypeSpec;
import org.apache.calcite.sql.SqlDelete;
import org.apache.calcite.sql.SqlDynamicParam;
import org.apache.calcite.sql.SqlExplainFormat;
import org.apache.calcite.sql.SqlExplainLevel;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlInsert;
import org.apache.calcite.sql.SqlIntervalQualifier;
import org.apache.calcite.sql.SqlJoin;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlLambda;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlMatchRecognize;
import org.apache.calcite.sql.SqlMerge;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlNumericLiteral;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlOperatorTable;
import org.apache.calcite.sql.SqlOrderBy;
import org.apache.calcite.sql.SqlPipeCall;
import org.apache.calcite.sql.SqlPipeInput;
import org.apache.calcite.sql.SqlPipeQuery;
import org.apache.calcite.sql.SqlPivot;
import org.apache.calcite.sql.SqlSampleSpec;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlSelectKeyword;
import org.apache.calcite.sql.SqlSetOperator;
import org.apache.calcite.sql.SqlSnapshot;
import org.apache.calcite.sql.SqlTableRef;
import org.apache.calcite.sql.SqlUnnestOperator;
import org.apache.calcite.sql.SqlUnpivot;
import org.apache.calcite.sql.SqlUpdate;
import org.apache.calcite.sql.SqlUtil;
import org.apache.calcite.sql.SqlValuesOperator;
import org.apache.calcite.sql.SqlWindow;
import org.apache.calcite.sql.SqlWith;
import org.apache.calcite.sql.SqlWithItem;
import org.apache.calcite.sql.fun.SqlCase;
import org.apache.calcite.sql.fun.SqlInOperator;
import org.apache.calcite.sql.fun.SqlInternalOperators;
import org.apache.calcite.sql.fun.SqlQuantifyOperator;
import org.apache.calcite.sql.fun.SqlRowOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlReturnTypeInference;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.TableFunctionReturnTypeInference;
import org.apache.calcite.sql.util.SqlBasicVisitor;
import org.apache.calcite.sql.util.SqlVisitor;
import org.apache.calcite.sql.validate.AggregatingSelectScope;
import org.apache.calcite.sql.validate.CollectNamespace;
import org.apache.calcite.sql.validate.DelegatingScope;
import org.apache.calcite.sql.validate.JoinScope;
import org.apache.calcite.sql.validate.ListScope;
import org.apache.calcite.sql.validate.MatchRecognizeScope;
import org.apache.calcite.sql.validate.MeasureScope;
import org.apache.calcite.sql.validate.ParameterScope;
import org.apache.calcite.sql.validate.PipeNamespace;
import org.apache.calcite.sql.validate.SelectScope;
import org.apache.calcite.sql.validate.SqlLambdaScope;
import org.apache.calcite.sql.validate.SqlMonotonicity;
import org.apache.calcite.sql.validate.SqlNameMatcher;
import org.apache.calcite.sql.validate.SqlQualified;
import org.apache.calcite.sql.validate.SqlUserDefinedTableFunction;
import org.apache.calcite.sql.validate.SqlUserDefinedTableMacro;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.calcite.sql.validate.SqlValidatorImpl;
import org.apache.calcite.sql.validate.SqlValidatorNamespace;
import org.apache.calcite.sql.validate.SqlValidatorScope;
import org.apache.calcite.sql.validate.SqlValidatorTable;
import org.apache.calcite.sql.validate.SqlValidatorUtil;
import org.apache.calcite.sql.validate.SqlWithItemTableRef;
import org.apache.calcite.sql2rel.SqlToRelConverter.Blackboard;
import org.apache.calcite.sql2rel.SqlToRelConverter.SqlIdentifierFinder;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.tools.RelBuilderFactory;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.calcite.util.ImmutableIntList;
import org.apache.calcite.util.Litmus;
import org.apache.calcite.util.NlsString;
import org.apache.calcite.util.NumberUtil;
import org.apache.calcite.util.Pair;
import org.apache.calcite.util.TimestampString;
import org.apache.calcite.util.Util;
import org.apache.calcite.util.trace.CalciteTrace;
import org.immutables.value.Value;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;

import java.lang.reflect.Type;
import java.math.BigDecimal;
import java.time.ZoneId;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;
import static org.apache.calcite.linq4j.Nullness.castNonNull;
import static org.apache.calcite.sql.SqlUtil.containsDefault;
import static org.apache.calcite.sql.SqlUtil.containsIn;
import static org.apache.calcite.sql.SqlUtil.stripAs;
import static org.apache.calcite.sql.type.SqlTypeUtil.equalSansNullability;
import static org.apache.calcite.sql.type.SqlTypeUtil.fromMeasure;
import static org.apache.calcite.sql.type.SqlTypeUtil.hasScale;
import static org.apache.calcite.sql.type.SqlTypeUtil.isApproximateNumeric;
import static org.apache.calcite.sql.type.SqlTypeUtil.isExactNumeric;
import static org.apache.calcite.sql.type.SqlTypeUtil.keepSourceTypeAndTargetNullability;
import static org.apache.calcite.sql.type.SqlTypeUtil.promoteToRowType;
import static org.apache.calcite.sql.validate.SqlValidatorUtil.addAlias;
import static org.apache.calcite.util.Static.RESOURCE;
import static org.apache.calcite.util.Util.first;
import static org.apache.calcite.util.Util.last;
import static org.apache.calcite.util.Util.skipLast;
import static org.apache.calcite.util.Util.transform;

/**
 * Converts a SQL parse tree (consisting of {@link org.apache.calcite.sql.SqlNode} objects) into a
 * relational algebra expression (consisting of {@link org.apache.calcite.rel.RelNode} objects).
 *
 * <p>The public entry points are: {@link #convertQuery}, {@link #convertExpression(SqlNode)}.
 *
 * <p>FLINK modifications are at lines
 *
 * <ol>
 *   <li>Added in FLINK-29081, FLINK-28682, FLINK-33395: Lines 711 ~ 728
 *   <li>Added in FLINK-24024: Lines 1516 ~ 1522
 *   <li>Added in FLINK-24024: Lines 1536 ~ 1575
 *   <li>Added in FLINK-37269: Lines 2340 ~ 2362
 *   <li>Added in FLINK-28682: Lines 2513 ~ 2530
 *   <li>Added in FLINK-28682: Lines 2567 ~ 2595
 *   <li>Added in FLINK-32474: Lines 2652 ~ 2654
 *   <li>Added in FLINK-32474: Lines 2658 ~ 2660
 *   <li>Added in FLINK-32474: Lines 2676 ~ 2678
 *   <li>Added in FLINK-32474: Lines 3119 ~ 3131
 *   <li>Added in FLINK-32474: Lines 3232 ~ 3266
 *   <li>Added in CALCITE-7589: Lines 3756 ~ 3781
 *   <li>Added in FLINK-39695: Lines 4880 ~ 4886, 4889 ~ 4893
 *   <li>Added in FLINK-39695: Lines 4899 ~ 4974
 *   <li>Added in FLINK-34312: Lines 6297 ~ 6308
 * </ol>
 *
 * <p>In official extension point (i.e. {@link #convertExtendedExpression(SqlNode, Blackboard)}):
 *
 * <ol>
 *   <li>FLINK-37269
 * </ol>
 */
@Value.Enclosing
public class SqlToRelConverter {
    // ~ Static fields/initializers ---------------------------------------------

    /** Default configuration. */
    public static final Config CONFIG =
            ImmutableSqlToRelConverter.Config.builder()
                    .withRelBuilderFactory(RelFactories.LOGICAL_BUILDER)
                    .withRelBuilderConfigTransform(c -> c.withPushJoinCondition(true))
                    .withHintStrategyTable(HintStrategyTable.EMPTY)
                    .build();

    protected static final Logger SQL2REL_LOGGER = CalciteTrace.getSqlToRelTracer();

    /** Size of the smallest IN list that will be converted to a semijoin to a static table. */
    public static final int DEFAULT_IN_SUB_QUERY_THRESHOLD = 20;

    @Deprecated // to be removed before 2.0
    public static final int DEFAULT_IN_SUBQUERY_THRESHOLD = DEFAULT_IN_SUB_QUERY_THRESHOLD;

    // ~ Instance fields --------------------------------------------------------

    public final @Nullable SqlValidator validator;
    protected final RexBuilder rexBuilder;
    protected final Prepare.CatalogReader catalogReader;
    protected final RelOptCluster cluster;
    private SubQueryConverter subQueryConverter;
    protected final Map<RelNode, Integer> leaves = new HashMap<>();
    private final List<@Nullable SqlDynamicParam> dynamicParamSqlNodes = new ArrayList<>();
    private final SqlOperatorTable opTab;
    protected final RelDataTypeFactory typeFactory;
    private final SqlNodeToRexConverter exprConverter;
    private final HintStrategyTable hintStrategies;
    private int explainParamCount;
    public final SqlToRelConverter.Config config;
    private final RelBuilder relBuilder;

    /**
     * Rewrites arithmetic into checked arithmetic; null if the conformance does not require checked
     * arithmetic.
     */
    private final @Nullable RexShuttle checkedConverter;

    /** Fields used in name resolution for correlated sub-queries. */
    private final Map<CorrelationId, DeferredLookup> mapCorrelToDeferred = new HashMap<>();

    /**
     * Stack of names of datasets requested by the <code>
     * TABLE(SAMPLE(&lt;datasetName&gt;, &lt;query&gt;))</code> construct.
     */
    private final Deque<String> datasetStack = new ArrayDeque<>();

    /**
     * Stack that contains the SqlInsert operator that is currently being processed. It is used used
     * for resolving DEFAULT expressions.
     */
    private final Deque<SqlCall> callStack = new ArrayDeque<>();

    /**
     * Mapping of non-correlated sub-queries that have been converted to their equivalent constants.
     * Used to avoid re-evaluating the sub-query if it's already been evaluated.
     */
    private final Map<SqlNode, RexNode> mapConvertedNonCorrSubqs = new HashMap<>();

    public final RelOptTable.ViewExpander viewExpander;

    // ~ Constructors -----------------------------------------------------------
    /**
     * Creates a converter.
     *
     * @param viewExpander Preparing statement
     * @param validator Validator
     * @param catalogReader Schema
     * @param planner Planner
     * @param rexBuilder Rex builder
     * @param convertletTable Expression converter
     */
    @Deprecated // to be removed before 2.0
    public SqlToRelConverter(
            RelOptTable.ViewExpander viewExpander,
            SqlValidator validator,
            Prepare.CatalogReader catalogReader,
            RelOptPlanner planner,
            RexBuilder rexBuilder,
            SqlRexConvertletTable convertletTable) {
        this(
                viewExpander,
                validator,
                catalogReader,
                RelOptCluster.create(planner, rexBuilder),
                convertletTable,
                SqlToRelConverter.config());
    }

    @Deprecated // to be removed before 2.0
    public SqlToRelConverter(
            RelOptTable.ViewExpander viewExpander,
            SqlValidator validator,
            Prepare.CatalogReader catalogReader,
            RelOptCluster cluster,
            SqlRexConvertletTable convertletTable) {
        this(
                viewExpander,
                validator,
                catalogReader,
                cluster,
                convertletTable,
                SqlToRelConverter.config());
    }

    /* Creates a converter. */
    public SqlToRelConverter(
            RelOptTable.ViewExpander viewExpander,
            @Nullable SqlValidator validator,
            Prepare.CatalogReader catalogReader,
            RelOptCluster cluster,
            SqlRexConvertletTable convertletTable,
            Config config) {
        this.viewExpander = viewExpander;
        this.opTab =
                (validator == null) ? SqlStdOperatorTable.instance() : validator.getOperatorTable();
        this.validator = validator;
        this.catalogReader = catalogReader;
        this.subQueryConverter = new NoOpSubQueryConverter();
        this.rexBuilder = cluster.getRexBuilder();
        this.typeFactory = rexBuilder.getTypeFactory();
        this.exprConverter = new SqlNodeToRexConverterImpl(convertletTable);
        this.explainParamCount = 0;
        this.config = requireNonNull(config, "config");
        this.relBuilder =
                config.getRelBuilderFactory()
                        .create(
                                cluster,
                                validator != null
                                        ? validator.getCatalogReader().unwrap(RelOptSchema.class)
                                        : null)
                        .transform(config.getRelBuilderConfigTransform());
        // Simplification assumes that arithmetic never throws, which is wrong for
        // checked arithmetic; so every expression is converted to checked
        // arithmetic as soon as it is built, before anything can simplify it
        this.checkedConverter =
                validator != null && validator.config().conformance().checkedArithmetic()
                        ? new ConvertToChecked(rexBuilder, true).converter
                        : null;
        this.hintStrategies = config.getHintStrategyTable();

        cluster.setHintStrategies(this.hintStrategies);
        this.cluster = requireNonNull(cluster, "cluster");
    }

    // ~ Methods ----------------------------------------------------------------

    private SqlValidator validator() {
        return requireNonNull(validator, "validator");
    }

    private <T extends SqlValidatorNamespace> T getNamespace(SqlNode node) {
        return requireNonNull(getNamespaceOrNull(node), () -> "Namespace is not found for " + node);
    }

    @SuppressWarnings("unchecked")
    private <T extends SqlValidatorNamespace> @Nullable T getNamespaceOrNull(SqlNode node) {
        return (T) validator().getNamespace(node);
    }

    /** Returns the RelOptCluster in use. */
    public RelOptCluster getCluster() {
        return cluster;
    }

    /** Returns the row-expression builder. */
    public RexBuilder getRexBuilder() {
        return rexBuilder;
    }

    /**
     * Returns the number of dynamic parameters encountered during translation; this must only be
     * called after {@link #convertQuery}.
     *
     * @return number of dynamic parameters
     */
    public int getDynamicParamCount() {
        return dynamicParamSqlNodes.size();
    }

    /**
     * Returns the type inferred for a dynamic parameter.
     *
     * @param index 0-based index of dynamic parameter
     * @return inferred type, never null
     */
    public RelDataType getDynamicParamType(int index) {
        SqlNode sqlNode = dynamicParamSqlNodes.get(index);
        if (sqlNode == null) {
            throw Util.needToImplement("dynamic param type inference");
        }
        return validator().getValidatedNodeType(sqlNode);
    }

    /**
     * Returns the current count of the number of dynamic parameters in an EXPLAIN PLAN statement.
     *
     * @param increment if true, increment the count
     * @return the current count before the optional increment
     */
    public int getDynamicParamCountInExplain(boolean increment) {
        int retVal = explainParamCount;
        if (increment) {
            ++explainParamCount;
        }
        return retVal;
    }

    /**
     * Returns the mapping of non-correlated sub-queries that have been converted to the constants
     * that they evaluate to.
     */
    public Map<SqlNode, RexNode> getMapConvertedNonCorrSubqs() {
        return mapConvertedNonCorrSubqs;
    }

    /**
     * Adds to the current map of non-correlated converted sub-queries the elements from another map
     * that contains non-correlated sub-queries that have been converted by another
     * SqlToRelConverter.
     *
     * @param alreadyConvertedNonCorrSubqs the other map
     */
    public void addConvertedNonCorrSubqs(Map<SqlNode, RexNode> alreadyConvertedNonCorrSubqs) {
        mapConvertedNonCorrSubqs.putAll(alreadyConvertedNonCorrSubqs);
    }

    /**
     * Sets a new SubQueryConverter. To have any effect, this must be called before any convert
     * method.
     *
     * @param converter new SubQueryConverter
     */
    public void setSubQueryConverter(SubQueryConverter converter) {
        subQueryConverter = converter;
    }

    /**
     * Sets the number of dynamic parameters in the current EXPLAIN PLAN statement.
     *
     * @param explainParamCount number of dynamic parameters in the statement
     */
    public void setDynamicParamCountInExplain(int explainParamCount) {
        assert config.isExplain();
        this.explainParamCount = explainParamCount;
    }

    private void checkConvertedType(SqlNode query, RelNode result, boolean unwrapMeasures) {
        if (query.isA(SqlKind.DML)) {
            return;
        }
        // Verify that conversion from SQL to relational algebra did
        // not perturb any type information.  (We can't do this if the
        // SQL statement is something like an INSERT which has no
        // validator type information associated with its result,
        // hence the namespace check above.)
        final List<RelDataTypeField> validatedFields =
                validator().getValidatedNodeType(query).getFieldList();
        final RelDataType validatedRowType =
                validator()
                        .getTypeFactory()
                        .createStructType(
                                transform(
                                        validatedFields,
                                        unwrapMeasures
                                                ? f -> fromMeasure(typeFactory, f.getType())
                                                : RelDataTypeField::getType),
                                SqlValidatorUtil.uniquify(
                                        Pair.left(validatedFields),
                                        catalogReader.nameMatcher().isCaseSensitive()));

        final List<RelDataTypeField> convertedFields =
                result.getRowType().getFieldList().subList(0, validatedFields.size());
        final RelDataType convertedRowType =
                validator().getTypeFactory().createStructType(convertedFields);

        if (!RelOptUtil.equal(
                "validated row type",
                validatedRowType,
                "converted row type",
                convertedRowType,
                Litmus.IGNORE)) {
            throw new AssertionError(
                    "Conversion to relational algebra failed to "
                            + "preserve datatypes:\n"
                            + "validated type:\n"
                            + validatedRowType.getFullTypeString()
                            + "\nconverted type:\n"
                            + convertedRowType.getFullTypeString()
                            + "\nrel:\n"
                            + RelOptUtil.toString(result));
        }
    }

    public RelNode flattenTypes(RelNode rootRel, boolean restructure) {
        RelStructuredTypeFlattener typeFlattener =
                new RelStructuredTypeFlattener(
                        relBuilder,
                        rexBuilder,
                        createToRelContext(ImmutableList.of()),
                        restructure);
        return typeFlattener.rewrite(rootRel);
    }

    /**
     * If sub-query is correlated and decorrelation is enabled, performs decorrelation.
     *
     * @param query Query
     * @param rootRel Root relational expression
     * @return New root relational expression after decorrelation
     */
    public RelNode decorrelate(SqlNode query, RelNode rootRel) {
        if (!config.isDecorrelationEnabled()) {
            return rootRel;
        }
        final RelNode result = decorrelateQuery(rootRel);
        if (result != rootRel) {
            checkConvertedType(query, result, false);
        }
        return result;
    }

    /**
     * Walks over a tree of relational expressions, replacing each {@link RelNode} with a 'slimmed
     * down' relational expression that projects only the fields required by its consumer.
     *
     * <p>This may make things easier for the optimizer, by removing crud that would expand the
     * search space, but is difficult for the optimizer itself to do it, because optimizer rules
     * must preserve the number and type of fields. Hence, this transform that operates on the
     * entire tree, similar to the {@link RelStructuredTypeFlattener type-flattening transform}.
     *
     * <p>Currently this functionality is disabled in farrago/luciddb; the default implementation of
     * this method does nothing.
     *
     * @param ordered Whether the relational expression must produce results in a particular order
     *     (typically because it has an ORDER BY at top level)
     * @param rootRel Relational expression that is at the root of the tree
     * @return Trimmed relational expression
     */
    public RelNode trimUnusedFields(boolean ordered, RelNode rootRel) {
        // Trim fields that are not used by their consumer.
        if (config.isTrimUnusedFields()) {
            final RelFieldTrimmer trimmer = newFieldTrimmer();
            final List<RelCollation> collations =
                    rootRel.getTraitSet().getTraits(RelCollationTraitDef.INSTANCE);
            rootRel = trimmer.trim(rootRel);
            if (!ordered
                    && collations != null
                    && !collations.isEmpty()
                    && !collations.equals(ImmutableList.of(RelCollations.EMPTY))) {
                final RelTraitSet traitSet =
                        rootRel.getTraitSet().replace(RelCollationTraitDef.INSTANCE, collations);
                rootRel = rootRel.copy(traitSet, rootRel.getInputs());
            }
            if (SQL2REL_LOGGER.isDebugEnabled()) {
                SQL2REL_LOGGER.debug(
                        RelOptUtil.dumpPlan(
                                "Plan after trimming unused fields",
                                rootRel,
                                SqlExplainFormat.TEXT,
                                SqlExplainLevel.EXPPLAN_ATTRIBUTES));
            }
        }
        return rootRel;
    }

    /**
     * Creates a RelFieldTrimmer.
     *
     * @return Field trimmer
     */
    protected RelFieldTrimmer newFieldTrimmer() {
        return new RelFieldTrimmer(validator, relBuilder);
    }

    /**
     * Converts an unvalidated query's parse tree into a relational expression.
     *
     * @param query Query to convert
     * @param needsValidation Whether to validate the query before converting; <code>false</code> if
     *     the query has already been validated.
     * @param top Whether the query is top-level, say if its result will become a JDBC result set;
     *     <code>false</code> if the query will be part of a view.
     */
    public RelRoot convertQuery(SqlNode query, final boolean needsValidation, final boolean top) {
        final boolean unwrapMeasures = !validator().config().embeddedQuery();
        if (needsValidation) {
            query = validator().validate(query);
        }

        final RelRoot root = convertQueryRecursive(query, top, null);
        RelNode result = root.rel;
        if (top) {
            if (unwrapMeasures) {
                result = unwrapMeasures(result);
            }
            if (isStream(query)) {
                result = new LogicalDelta(cluster, result.getTraitSet(), result);
            }
        }
        final RelCollation collation =
                query.isA(SqlKind.DML) ? RelCollations.EMPTY : collation(query, root, top);
        checkConvertedType(query, result, top && unwrapMeasures);

        if (SQL2REL_LOGGER.isDebugEnabled()) {
            SQL2REL_LOGGER.debug(
                    RelOptUtil.dumpPlan(
                            "Plan after converting SqlNode to RelNode",
                            result,
                            SqlExplainFormat.TEXT,
                            SqlExplainLevel.EXPPLAN_ATTRIBUTES));
        }

        final RelDataType validatedRowType = validator().getValidatedNodeType(query);
        List<RelHint> hints = new ArrayList<>();
        if (query.getKind() == SqlKind.SELECT) {
            final SqlSelect select = (SqlSelect) query;
            if (select.hasHints()) {
                hints = SqlUtil.getRelHint(hintStrategies, select.getHints());
            }
        }

        if (config.isAddJsonTypeOperatorEnabled()) {
            result = result.accept(new NestedJsonFunctionRelRewriter());
        }

        // ----- FLINK MODIFICATION BEGIN -----
        // propagate the hints.
        // The method FlinkRelOptUtil#propagateRelHints not only finds and propagates hints
        // throughout the entire rel tree but also within subqueries.
        result = FlinkRelOptUtil.propagateRelHints(result, false);

        // replace all query hints with upper case
        result = FlinkHints.capitalizeQueryHints(result);

        // clear query hints which are propagated into wrong query block
        // The hint QueryBlockAlias will be added when building a RelNode tree before. It is used to
        // distinguish the query block in the SQL.
        result = result.accept(new ClearQueryHintsWithInvalidPropagationShuttle());

        // clear the hints on some nodes where these hints should not be attached
        result = FlinkHints.clearQueryHintsOnUnmatchedNodes(result);

        // ----- FLINK MODIFICATION END -----

        return RelRoot.of(result, validatedRowType, query.getKind())
                .withCollation(collation)
                .withHints(hints);
    }

    /**
     * If any of the fields of {@code r} are measures, wraps them in calls to the {@code M2V}
     * function.
     */
    private RelNode unwrapMeasures(RelNode r) {
        if (r.getRowType().getFieldList().stream().anyMatch(f -> f.getType().isMeasure())) {
            return relBuilder
                    .push(r)
                    .project(
                            relBuilder.fields().stream()
                                    .map(this::measureToValue)
                                    .collect(toImmutableList()),
                            relBuilder.peek().getRowType().getFieldNames())
                    .build();
        }
        return r;
    }

    private RexNode measureToValue(RexNode e) {
        return e.getType().isMeasure() ? relBuilder.call(SqlInternalOperators.M2V, e) : e;
    }

    private static boolean isStream(SqlNode query) {
        if (query instanceof SqlPipeCall) {
            // A pipeline is a stream if the query it starts from is one. If that is
            // a WITH, look at its body.
            SqlNode input = ((SqlPipeCall) query).getQuery();
            while (input instanceof SqlWith) {
                input = ((SqlWith) input).body;
            }
            return isStream(input);
        }
        return query instanceof SqlSelect
                && ((SqlSelect) query).isKeywordPresent(SqlSelectKeyword.STREAM);
    }

    /**
     * Returns whether {@code scope} is the scope of a pipe operator's surrogate SELECT, whose
     * children are the tables of the operator's input (see {@link Blackboard#setPipeInput}).
     */
    private static boolean readsPipeInput(@Nullable SqlValidatorScope scope) {
        return scope instanceof SelectScope
                && ((SelectScope) scope).getNode().getFrom() instanceof SqlPipeInput;
    }

    public static boolean isOrdered(SqlNode query) {
        switch (query.getKind()) {
            case SELECT:
                SqlNodeList orderList = ((SqlSelect) query).getOrderList();
                return orderList != null && !orderList.isEmpty();
            case WITH:
                return isOrdered(((SqlWith) query).body);
            case ORDER_BY:
                return !((SqlOrderBy) query).orderList.isEmpty();
            case PIPE_CALL:
                // Each pipe operator keeps its input's order.
                return isOrdered(((SqlPipeCall) query).getQuery());
            default:
                return false;
        }
    }

    /**
     * Returns the order of the rows of {@code query}, which has been converted to {@code root};
     * empty if it is not ordered or its sort was removed.
     */
    private RelCollation collation(SqlNode query, RelRoot root, boolean top) {
        if (!isOrdered(query) || removeSortInSubQuery(top)) {
            return RelCollations.EMPTY;
        }
        // For SELECT, we need to call requiredCollation to track down its
        // Sort. In other cases (e.g. WITH, pipe syntax) we can use the
        // root.collation that was built during conversion.
        return query.getKind() == SqlKind.SELECT ? requiredCollation(root.rel) : root.collation;
    }

    private static RelCollation requiredCollation(RelNode r) {
        if (r instanceof Sort) {
            return ((Sort) r).collation;
        }
        if (r instanceof Project) {
            return requiredCollation(((Project) r).getInput());
        }
        if (r instanceof Filter) {
            return requiredCollation(((Filter) r).getInput());
        }
        if (r instanceof Delta) {
            return requiredCollation(((Delta) r).getInput());
        }
        throw new AssertionError();
    }

    /** Converts a SELECT statement's parse tree into a relational expression. */
    public RelNode convertSelect(SqlSelect select, boolean top) {
        final SqlValidatorScope selectScope = validator().getWhereScope(select);
        final MeasureScope measureScope = (MeasureScope) validator().getMeasureScope(select);
        final Blackboard bb = createBlackboard(selectScope, null, top);
        final Blackboard measureBb = new MeasureBlackboard(measureScope, bb);
        convertSelectImpl(bb, measureBb, select);
        return castNonNull(bb.root);
    }

    /** Factory method for creating translation workspace. */
    protected Blackboard createBlackboard(
            SqlValidatorScope scope, @Nullable Map<String, RexNode> nameToNodeMap, boolean top) {
        return new Blackboard(scope, nameToNodeMap, top);
    }

    /** Implementation of {@link #convertSelect(SqlSelect, boolean)}; derived class may override. */
    protected void convertSelectImpl(
            final Blackboard bb, final Blackboard measureBb, SqlSelect select) {
        convertFrom(bb, select.getFrom());

        // We would like to remove ORDER BY clause from an expanded view, except if
        // it is top-level or affects semantics.
        //
        // Top-level example. Given the view definition
        //   CREATE VIEW v AS SELECT * FROM t ORDER BY x
        // we would retain the view's ORDER BY in
        //   SELECT * FROM v
        // or
        //   SELECT * FROM v WHERE y = 5
        // but remove the view's ORDER BY in
        //   SELECT * FROM v ORDER BY z
        // and
        //   SELECT deptno, COUNT(*) FROM v GROUP BY deptno
        // because the ORDER BY and GROUP BY mean that the view is not 'top level' in
        // the query.
        //
        // Semantics example. Given the view definition
        //   CREATE VIEW v2 AS SELECT * FROM t ORDER BY x LIMIT 10
        // we would never remove the ORDER BY, because "ORDER BY ... LIMIT" is about
        // semantics. It is not a 'pure order'. Similarly "ORDER BY x OFFSET 5".
        if (RelOptUtil.isPureOrder(castNonNull(bb.root)) && config.isRemoveSortInSubQuery()) {
            // Remove the Sort if the view is at the top level. Also remove the Sort
            // if there are other nodes, which will cause the view to be in the
            // sub-query.
            if (!bb.top
                    || validator().isAggregate(select)
                    || select.isDistinct()
                    || select.hasOrderBy()
                    || select.getFetch() != null
                    || select.getOffset() != null) {
                bb.setRoot(castNonNull(bb.root).getInput(0), true);
            }
        }

        convertWhere(bb, select.getWhere());

        final List<SqlNode> orderExprList = new ArrayList<>();
        final List<RelFieldCollation> collationList = new ArrayList<>();
        gatherOrderExprs(bb, select, select.getOrderList(), orderExprList, collationList);
        final RelCollation collation = cluster.traitSet().canonize(RelCollations.of(collationList));

        convertSelectList(
                bb, measureBb, select, orderExprList, ImmutableList.of(), select.getQualify());

        if (select.isDistinct()) {
            distinctify(bb, true);
        }

        if (select.isDistinctOn()) {
            convertDistinctOn(bb, select, collationList);
        }

        convertOrder(select, bb, collation, orderExprList, select.getOffset(), select.getFetch());

        if (select.hasHints()) {
            final List<RelHint> hints = SqlUtil.getRelHint(hintStrategies, select.getHints());
            // Attach the hints to the first Hintable node we found from the root node.
            bb.setRoot(
                    bb.root()
                            .accept(
                                    new RelShuttleImpl() {
                                        boolean attached = false;

                                        @Override
                                        public RelNode visitChild(
                                                RelNode parent, int i, RelNode child) {
                                            if (parent instanceof Hintable && !attached) {
                                                attached = true;
                                                return ((Hintable) parent).attachHints(hints);
                                            } else {
                                                return super.visitChild(parent, i, child);
                                            }
                                        }
                                    }),
                    true);
        } else {
            bb.setRoot(bb.root(), true);
        }
    }

    /**
     * The translation of 'SELECT ... FROM ... [GROUP BY ...] [HAVING ...]' uses an {@link
     * org.apache.calcite.rel.core.Aggregate}.
     *
     * <p>For example, {@code SELECT DISTINCT x FROM t ORDER BY y} is converted to an {@code
     * Aggregate} on {@code (x, y)} if {@code y} is deterministic. If {@code y} is non-deterministic
     * (e.g. {@code RAND()}), it is converted to an {@code Aggregate} on {@code x}, and {@code y} is
     * applied over the result.
     *
     * <p>If the SELECT clause contains duplicate expressions, adds {@link
     * org.apache.calcite.rel.logical.LogicalProject}s so that we are grouping on the minimal set of
     * keys. The performance gain isn't huge, but it is difficult to detect these duplicate
     * expressions later.
     *
     * @param bb Blackboard
     * @param checkForDupExprs Check for duplicate expressions
     */
    private void distinctify(Blackboard bb, boolean checkForDupExprs) {
        // Look for duplicate expressions in the project.
        // Say we have 'select x, y, x, z'.
        // Then dups will be {[2, 0]}
        // and oldToNew will be {[0, 0], [1, 1], [2, 0], [3, 2]}
        if (bb.root == null) {
            throw new IllegalArgumentException("rel must not be null");
        }
        final RelNode rel = bb.root;
        int groupCount = rel.getRowType().getFieldCount();
        if (bb.scope != null && bb.scope.getNode() instanceof SqlSelect) {
            groupCount = validator().getValidatedNodeType(bb.scope.getNode()).getFieldCount();
        }
        distinctify(bb, checkForDupExprs, groupCount);
    }

    /**
     * The translation of 'SELECT ... FROM ... [GROUP BY ...] [HAVING ...]' uses an {@link
     * org.apache.calcite.rel.core.Aggregate}.
     *
     * <p>For example, {@code SELECT DISTINCT x FROM t ORDER BY y} is converted to an {@code
     * Aggregate} on {@code (x, y)} if {@code y} is deterministic. If {@code y} is non-deterministic
     * (e.g. {@code RAND()}), it is converted to an {@code Aggregate} on {@code x}, and {@code y} is
     * applied over the result.
     *
     * <p>If the SELECT clause contains duplicate expressions, adds {@link
     * org.apache.calcite.rel.logical.LogicalProject}s so that we are grouping on the minimal set of
     * keys. The performance gain isn't huge, but it is difficult to detect these duplicate
     * expressions later.
     *
     * @param bb Blackboard
     * @param checkForDupExprs Check for duplicate expressions
     * @param groupCount Number of fields in the SELECT clause
     */
    private void distinctify(Blackboard bb, boolean checkForDupExprs, int groupCount) {
        if (bb.root == null) {
            throw new IllegalArgumentException("rel must not be null");
        }
        RelNode rel = bb.root;

        // 1. Handle duplicate expressions in the Project if requested.
        if (checkForDupExprs && (rel instanceof LogicalProject)) {
            final LogicalProject project = (LogicalProject) rel;
            final List<RexNode> projectExprs = project.getProjects();
            final List<Integer> origins = new ArrayList<>();
            final Map<RexNode, Integer> seen = new HashMap<>();
            for (int i = 0; i < projectExprs.size(); i++) {
                Integer first = seen.putIfAbsent(projectExprs.get(i), i);
                origins.add(first != null ? first : i);
            }

            if (seen.size() < projectExprs.size()) {
                final List<RelDataTypeField> fields = rel.getRowType().getFieldList();
                final PairList<RexNode, String> newProjects = PairList.of();
                final List<Integer> mapping = new ArrayList<>();
                for (int i = 0; i < fields.size(); i++) {
                    if (origins.get(i) == i) {
                        mapping.add(newProjects.size());
                        newProjects.add(projectExprs.get(i), fields.get(i).getName());
                    } else {
                        mapping.add(-1);
                    }
                }
                bb.setRoot(
                        LogicalProject.create(
                                project.getInput(),
                                project.getHints(),
                                newProjects.leftList(),
                                newProjects.rightList(),
                                project.getVariablesSet()),
                        false);

                int newGroupCount = 0;
                for (int i = 0; i < groupCount; i++) {
                    if (origins.get(i) == i) {
                        newGroupCount++;
                    }
                }
                distinctify(bb, false, newGroupCount);

                final RelNode distinctRel = bb.root();
                final PairList<RexNode, String> undoProjects = PairList.of();
                for (int i = 0; i < fields.size(); i++) {
                    final int origin = origins.get(i);
                    final int newIdx = mapping.get(origin);
                    undoProjects.add(
                            rexBuilder.makeInputRef(distinctRel, newIdx), fields.get(i).getName());
                }

                bb.setRoot(
                        LogicalProject.create(
                                distinctRel,
                                ImmutableList.of(),
                                undoProjects.leftList(),
                                undoProjects.rightList(),
                                ImmutableSet.of()),
                        false);
                return;
            }
        }

        // 2. Determine group set and mapping for non-deterministic columns.
        final int totalCount = rel.getRowType().getFieldCount();
        final Project project = rel instanceof Project ? (Project) rel : null;
        final ImmutableBitSet.Builder groupSetBuilder = ImmutableBitSet.builder();

        for (int i = 0; i < totalCount; i++) {
            if (i < groupCount
                    || project == null
                    || RexUtil.isDeterministic(project.getProjects().get(i))) {
                groupSetBuilder.set(i);
            }
        }

        final ImmutableBitSet groupSet = groupSetBuilder.build();
        if (groupSet.cardinality() == totalCount) {
            bb.setRoot(
                    createAggregate(bb, groupSet, ImmutableList.of(groupSet), ImmutableList.of()),
                    false);
            return;
        }

        // 3. Handle non-deterministic ORDER BY columns using the mapping.
        final List<RexNode> bottomExprs = new ArrayList<>();
        final List<String> bottomNames = new ArrayList<>();
        for (int i : groupSet) {
            bottomExprs.add(castNonNull(project).getProjects().get(i));
            bottomNames.add(rel.getRowType().getFieldNames().get(i));
        }

        final Project bottomProject = castNonNull(project);
        bb.setRoot(
                LogicalProject.create(
                        bottomProject.getInput(),
                        bottomProject.getHints(),
                        bottomExprs,
                        bottomNames,
                        bottomProject.getVariablesSet()),
                false);

        final ImmutableBitSet aggGroupSet = ImmutableBitSet.range(groupSet.cardinality());
        bb.setRoot(
                createAggregate(bb, aggGroupSet, ImmutableList.of(aggGroupSet), ImmutableList.of()),
                false);

        final RelNode aggregate = bb.root();
        final RexShuttle shuttle =
                new RexShuttle() {
                    @Override
                    public RexNode visitInputRef(RexInputRef ref) {
                        int idx = groupSet.indexOf(ref.getIndex());
                        return idx >= 0
                                ? rexBuilder.makeInputRef(aggregate, idx)
                                : super.visitInputRef(ref);
                    }
                };

        final List<RexNode> topExprs = new ArrayList<>();
        for (int i = 0; i < totalCount; i++) {
            int idx = groupSet.indexOf(i);
            if (idx >= 0) {
                topExprs.add(rexBuilder.makeInputRef(aggregate, idx));
            } else {
                topExprs.add(bottomProject.getProjects().get(i).accept(shuttle));
            }
        }
        bb.setRoot(
                LogicalProject.create(
                        aggregate,
                        ImmutableList.of(),
                        topExprs,
                        rel.getRowType().getFieldNames(),
                        ImmutableSet.of()),
                false);
    }

    /**
     * Converts a SELECT DISTINCT ON clause into a relational expression using ROW_NUMBER() window
     * function.
     */
    private void convertDistinctOn(
            Blackboard bb, SqlSelect select, List<RelFieldCollation> collationList) {
        if (bb.root == null) {
            throw new IllegalArgumentException("rel must not be null");
        }
        final SqlNodeList distinctOn = requireNonNull(select.getDistinctOn(), "distinctOn");

        relBuilder.push(bb.root());
        final RelDataType inputRowType = bb.root().getRowType();

        // Build PARTITION BY expressions from DISTINCT ON.
        // DISTINCT ON expressions are a prefix of ORDER BY,
        // so we can use the field indices from collationList.
        final List<RexNode> partitionKeys = new ArrayList<>();
        for (int i = 0; i < distinctOn.size(); i++) {
            RelFieldCollation fieldCollation = collationList.get(i);
            partitionKeys.add(
                    rexBuilder.makeInputRef(inputRowType, fieldCollation.getFieldIndex()));
        }

        // Build ORDER BY expressions for the window function
        final List<RexFieldCollation> orderKeys = new ArrayList<>();
        for (RelFieldCollation fieldCollation : collationList) {
            RexNode ref = rexBuilder.makeInputRef(inputRowType, fieldCollation.getFieldIndex());
            final Set<SqlKind> kinds = new HashSet<>();
            if (fieldCollation.getDirection() == RelFieldCollation.Direction.DESCENDING) {
                kinds.add(SqlKind.DESCENDING);
            }
            switch (fieldCollation.nullDirection) {
                case FIRST:
                    kinds.add(SqlKind.NULLS_FIRST);
                    break;
                case LAST:
                    kinds.add(SqlKind.NULLS_LAST);
                    break;
                default:
                    break;
            }
            orderKeys.add(new RexFieldCollation(ref, kinds));
        }

        final RelDataType bigintType = typeFactory.createSqlType(SqlTypeName.BIGINT);
        final RexNode rowNumber =
                rexBuilder.makeOver(
                        bigintType,
                        SqlStdOperatorTable.ROW_NUMBER,
                        ImmutableList.of(),
                        partitionKeys,
                        ImmutableList.copyOf(orderKeys),
                        RexWindowBounds.UNBOUNDED_PRECEDING,
                        RexWindowBounds.CURRENT_ROW,
                        RexWindowExclusion.EXCLUDE_NO_OTHER,
                        true,
                        true,
                        false,
                        false,
                        false);

        // Add ROW_NUMBER as the last column
        final List<RexNode> fields = new ArrayList<>(relBuilder.fields());
        fields.add(rowNumber);
        relBuilder.project(fields);

        // Filter rn = 1
        relBuilder.filter(
                relBuilder.equals(
                        Util.last(relBuilder.fields()), relBuilder.literal(BigDecimal.ONE)));

        // Remove the ROW_NUMBER column
        relBuilder.project(Util.skipLast(relBuilder.fields()));

        bb.setRoot(relBuilder.build(), false);
    }

    /**
     * Converts a query's ORDER BY clause, if any.
     *
     * <p>Ignores the ORDER BY clause if the query is not top-level and FETCH or OFFSET are not
     * present.
     *
     * @param select Query
     * @param bb Blackboard
     * @param collation Collation list
     * @param orderExprList Method populates this list with orderBy expressions not present in
     *     selectList
     * @param offset Expression for number of rows to discard before returning first row
     * @param fetch Expression for number of rows to fetch
     */
    protected void convertOrder(
            SqlSelect select,
            Blackboard bb,
            RelCollation collation,
            List<SqlNode> orderExprList,
            @Nullable SqlNode offset,
            @Nullable SqlNode fetch) {
        if (removeSortInSubQuery(bb.top)
                || select.getOrderList() == null
                || select.getOrderList().isEmpty()) {
            assert removeSortInSubQuery(bb.top) || collation.getFieldCollations().isEmpty();
            if ((offset == null
                            || (offset instanceof SqlLiteral
                                    && Objects.equals(
                                            ((SqlLiteral) offset).bigDecimalValue(),
                                            BigDecimal.ZERO)))
                    && fetch == null) {
                // DISTINCT ON may have added ORDER BY expressions; remove them
                removeOrderExprs(bb, orderExprList);
                return;
            }
        }

        // Create a sorter using the previously constructed collations.
        bb.setRoot(
                LogicalSort.create(
                        bb.root(),
                        collation,
                        offset == null ? null : convertExpression(offset),
                        fetch == null ? null : convertExpression(fetch)),
                false);

        removeOrderExprs(bb, orderExprList);
    }

    /** Removes the expressions that were added to the project list only to sort the result. */
    private void removeOrderExprs(Blackboard bb, List<SqlNode> orderExprList) {
        // If extra expressions were added to the project list for sorting,
        // add another project to remove them. But make the collation empty, because
        // we can't represent the real collation.
        //
        // If it is the top node, use the real collation, but don't trim fields.
        if (!orderExprList.isEmpty() && !bb.top) {
            final List<RexNode> exprs = new ArrayList<>();
            final RelDataType rowType = bb.root().getRowType();
            final int fieldCount = rowType.getFieldCount() - orderExprList.size();
            for (int i = 0; i < fieldCount; i++) {
                exprs.add(rexBuilder.makeInputRef(bb.root(), i));
            }
            bb.setRoot(
                    LogicalProject.create(
                            bb.root(),
                            ImmutableList.of(),
                            exprs,
                            rowType.getFieldNames().subList(0, fieldCount),
                            ImmutableSet.of()),
                    false);
        }
    }

    /**
     * Returns whether we should remove the sort for the subsequent query conversion.
     *
     * @param top Whether the rel to convert is the root of the query
     */
    private boolean removeSortInSubQuery(boolean top) {
        return config.isRemoveSortInSubQuery() && !top;
    }

    /**
     * Push down all the NOT logical operators into any IN/NOT IN operators.
     *
     * @param scope Scope where {@code sqlNode} occurs
     * @param sqlNode the root node from which to look for NOT operators
     * @return the transformed SqlNode representation with NOT pushed down.
     */
    private static SqlNode pushDownNotForIn(SqlValidatorScope scope, SqlNode sqlNode) {
        if (!(sqlNode instanceof SqlCall) || !containsIn(sqlNode)) {
            return sqlNode;
        }
        final SqlCall sqlCall = (SqlCall) sqlNode;
        switch (sqlCall.getKind()) {
            case AND:
            case OR:
                final List<SqlNode> operands = new ArrayList<>();
                for (SqlNode operand : sqlCall.getOperandList()) {
                    operands.add(pushDownNotForIn(scope, operand));
                }
                final SqlCall newCall =
                        sqlCall.getOperator().createCall(sqlCall.getParserPosition(), operands);
                return reg(scope, newCall);

            case NOT:
                assert sqlCall.operand(0) instanceof SqlCall;
                final SqlCall call = sqlCall.operand(0);
                switch (sqlCall.operand(0).getKind()) {
                    case CASE:
                        final SqlCase caseNode = (SqlCase) call;
                        final SqlNodeList thenOperands = new SqlNodeList(SqlParserPos.ZERO);

                        for (SqlNode thenOperand : caseNode.getThenOperands()) {
                            final SqlCall not =
                                    SqlStdOperatorTable.NOT.createCall(
                                            SqlParserPos.ZERO, thenOperand);
                            thenOperands.add(pushDownNotForIn(scope, reg(scope, not)));
                        }
                        SqlNode elseOperand =
                                requireNonNull(
                                        caseNode.getElseOperand(),
                                        () -> "getElseOperand for " + caseNode);
                        if (!SqlUtil.isNull(elseOperand)) {
                            // "not(unknown)" is "unknown", so no need to simplify
                            final SqlCall not =
                                    SqlStdOperatorTable.NOT.createCall(
                                            SqlParserPos.ZERO, elseOperand);
                            elseOperand = pushDownNotForIn(scope, reg(scope, not));
                        }

                        return reg(
                                scope,
                                SqlStdOperatorTable.CASE.createCall(
                                        SqlParserPos.ZERO,
                                        caseNode.getValueOperand(),
                                        caseNode.getWhenOperands(),
                                        thenOperands,
                                        elseOperand));

                    case AND:
                        final List<SqlNode> orOperands = new ArrayList<>();
                        for (SqlNode operand : call.getOperandList()) {
                            orOperands.add(
                                    pushDownNotForIn(
                                            scope,
                                            reg(
                                                    scope,
                                                    SqlStdOperatorTable.NOT.createCall(
                                                            SqlParserPos.ZERO, operand))));
                        }
                        return reg(
                                scope,
                                SqlStdOperatorTable.OR.createCall(SqlParserPos.ZERO, orOperands));

                    case OR:
                        final List<SqlNode> andOperands = new ArrayList<>();
                        for (SqlNode operand : call.getOperandList()) {
                            andOperands.add(
                                    pushDownNotForIn(
                                            scope,
                                            reg(
                                                    scope,
                                                    SqlStdOperatorTable.NOT.createCall(
                                                            SqlParserPos.ZERO, operand))));
                        }
                        return reg(
                                scope,
                                SqlStdOperatorTable.AND.createCall(SqlParserPos.ZERO, andOperands));

                    case NOT:
                        assert call.operandCount() == 1;
                        return pushDownNotForIn(scope, call.operand(0));

                    case NOT_IN:
                        return reg(
                                scope,
                                SqlStdOperatorTable.IN.createCall(
                                        SqlParserPos.ZERO, call.getOperandList()));

                    case IN:
                        return reg(
                                scope,
                                SqlStdOperatorTable.NOT_IN.createCall(
                                        SqlParserPos.ZERO, call.getOperandList()));
                    default:
                        break;
                }
                break;
            default:
                break;
        }
        return sqlNode;
    }

    /**
     * Registers with the validator a {@link SqlNode} that has been created during the Sql-to-Rel
     * process.
     */
    private static SqlNode reg(SqlValidatorScope scope, SqlNode e) {
        scope.getValidator().deriveType(scope, e);
        return e;
    }

    private RexNode simplifyPredicate(RexNode predicate) {
        final RexNode converted = RexUtil.removeNullabilityCast(typeFactory, predicate);
        List<RexNode> conjuncts = RelOptUtil.conjunctions(converted);
        List<RexNode> simplified =
                conjuncts.stream()
                        .map(e -> RexSimplify.simplifyComparisonWithNull(e, rexBuilder))
                        .collect(Collectors.toList());
        return RexUtil.composeConjunction(rexBuilder, simplified);
    }

    /**
     * Converts a WHERE clause.
     *
     * @param bb Blackboard
     * @param where WHERE clause, may be null
     */
    private void convertWhere(final Blackboard bb, final @Nullable SqlNode where) {
        if (where == null) {
            return;
        }
        SqlNode newWhere = pushDownNotForIn(bb.scope, where);
        replaceSubQueries(bb, newWhere, RelOptUtil.Logic.UNKNOWN_AS_FALSE);
        final RexNode convertedWhere = bb.convertExpression(newWhere);
        final RexNode convertedWhere2 = simplifyPredicate(convertedWhere);

        // only allocate filter if the condition is not TRUE
        if (convertedWhere2.isAlwaysTrue()) {
            return;
        }

        bb.setRoot(createFilterWithVariables(bb, convertedWhere2), false);
    }

    /**
     * Creates a Filter on the root of a blackboard, with the correlation variables that its
     * condition uses.
     */
    private RelNode createFilterWithVariables(Blackboard bb, RexNode condition) {
        final RelFactories.FilterFactory filterFactory = RelFactories.DEFAULT_FILTER_FACTORY;
        final RelNode filter = filterFactory.createFilter(bb.root(), condition, ImmutableSet.of());
        final CorrelationUse p = getCorrelationUse(bb, filter);
        if (p == null) {
            return filter;
        }
        assert p.r instanceof Filter;
        Filter f = (Filter) p.r;
        return LogicalFilter.create(f.getInput(), f.getCondition(), ImmutableSet.of(p.id));
    }

    private void replaceSubQueries(
            final Blackboard bb, final SqlNode expr, RelOptUtil.Logic logic) {
        findSubQueries(bb, expr, logic, false);
        for (SubQuery node : bb.subQueryList) {
            substituteSubQuery(bb, node);
        }
    }

    private void substituteSubQuery(Blackboard bb, SubQuery subQuery) {
        if (subQuery.expr != null) {
            // Already done.
            return;
        }

        final SqlBasicCall call;
        final RelNode rel;
        final SqlNode query;
        final RelOptUtil.Exists converted;
        switch (subQuery.node.getKind()) {
            case CURSOR:
                convertCursor(bb, subQuery);
                return;

            case ARRAY_QUERY_CONSTRUCTOR:
            case MAP_QUERY_CONSTRUCTOR:
            case MULTISET_QUERY_CONSTRUCTOR:
                if (!config.isExpand()) {
                    return;
                }
            // fall through
            case MULTISET_VALUE_CONSTRUCTOR:
                rel = convertMultisets(ImmutableList.of(subQuery.node), bb);
                subQuery.expr = bb.register(rel, JoinRelType.INNER);
                return;

            case IN:
            case NOT_IN:
            case SOME:
            case ALL:
                call = (SqlBasicCall) subQuery.node;
                query = call.operand(1);

                final SqlNode leftKeyNode = call.operand(0);

                final List<SqlNode> leftSqlKeys;
                switch (leftKeyNode.getKind()) {
                    case ROW:
                        leftSqlKeys =
                                new ArrayList<>(((SqlBasicCall) leftKeyNode).getOperandList());
                        break;
                    default:
                        leftSqlKeys = ImmutableList.of(leftKeyNode);
                }

                if (query instanceof SqlNodeList) {
                    SqlNodeList valueList = (SqlNodeList) query;
                    // When the list size under the threshold or the list references columns, we
                    // convert to OR.
                    if (valueList.size() < config.getInSubQueryThreshold()
                            || valueList.accept(new SqlIdentifierFinder())) {
                        subQuery.expr =
                                convertInToOr(
                                        bb,
                                        leftSqlKeys,
                                        valueList,
                                        (SqlInOperator) call.getOperator());
                        return;
                    }

                    // Otherwise, let convertExists translate
                    // values list into an inline table for the
                    // reference to Q below.
                }

                final RelDataType targetRowType =
                        promoteToRowType(
                                typeFactory, validator().getValidatedNodeType(leftKeyNode), null);

                if (!config.isExpand()) {
                    if (query instanceof SqlNodeList) {
                        convertNodeListToSubQuery(
                                bb, subQuery, query, leftKeyNode, targetRowType, call);
                        return;
                    }
                    return;
                }

                final List<RexNode> leftKeys =
                        leftSqlKeys.stream().map(bb::convertExpression).collect(toImmutableList());

                // Project out the search columns from the left side

                // Q1:
                // "select from emp where emp.deptno in (select col1 from T)"
                //
                // is converted to
                //
                // "select from
                //   emp inner join (select distinct col1 from T)) q
                //   on emp.deptno = q.col1
                //
                // Q2:
                // "select from emp where emp.deptno not in (Q)"
                //
                // is converted to
                //
                // "select from
                //   emp left outer join (select distinct col1, TRUE from T) q
                //   on emp.deptno = q.col1
                //   where emp.deptno <> null
                //         and q.indicator <> TRUE"
                //
                // Note: Sub-query can be used as SqlUpdate#condition like below:
                //
                //   UPDATE emp
                //   SET empno = 1 WHERE emp.empno IN (
                //     SELECT emp.empno FROM emp WHERE emp.empno = 2)
                //
                // In such case, when converting SqlUpdate#condition, bb.root is null
                // and it makes no sense to do the sub-query substitution.
                // Instead, we convert to a RexSubQuery which can be optimized later.
                if (bb.root == null) {
                    if (query instanceof SqlNodeList) {
                        convertNodeListToSubQuery(
                                bb, subQuery, query, leftKeyNode, targetRowType, call);
                    }
                    return;
                }

                final boolean notIn = call.getOperator().kind == SqlKind.NOT_IN;
                converted =
                        convertExists(
                                query,
                                RelOptUtil.SubQueryType.IN,
                                subQuery.logic,
                                notIn,
                                targetRowType);
                if (converted.indicator) {
                    // Generate
                    //    emp CROSS JOIN (SELECT COUNT(*) AS c,
                    //                       COUNT(deptno) AS ck FROM dept)
                    final RelDataType longType = typeFactory.createSqlType(SqlTypeName.BIGINT);
                    final RelNode seek = converted.r.getInput(0); // fragile
                    final int keyCount = leftKeys.size();
                    final List<Integer> args = ImmutableIntList.range(0, keyCount);
                    LogicalAggregate aggregate =
                            LogicalAggregate.create(
                                    seek,
                                    ImmutableList.of(),
                                    ImmutableBitSet.of(),
                                    null,
                                    ImmutableList.of(
                                            AggregateCall.create(
                                                    call.getParserPosition(),
                                                    SqlStdOperatorTable.COUNT,
                                                    false,
                                                    false,
                                                    false,
                                                    ImmutableList.of(),
                                                    ImmutableList.of(),
                                                    -1,
                                                    null,
                                                    RelCollations.EMPTY,
                                                    longType,
                                                    null),
                                            AggregateCall.create(
                                                    call.getParserPosition(),
                                                    SqlStdOperatorTable.COUNT,
                                                    false,
                                                    false,
                                                    false,
                                                    ImmutableList.of(),
                                                    args,
                                                    -1,
                                                    null,
                                                    RelCollations.EMPTY,
                                                    longType,
                                                    null)));
                    // seek may reference the outer query; createJoin then returns
                    // a Correlate that binds the variable.
                    final RelNode join =
                            createJoin(
                                    bb,
                                    bb.root(),
                                    aggregate,
                                    rexBuilder.makeLiteral(true),
                                    JoinRelType.INNER);
                    // As in Blackboard.register, keep the group by mapping for the new root
                    final Map<Integer, Integer> projection =
                            bb.mapRootRelToFieldProjection.get(bb.root());
                    if (projection != null) {
                        bb.mapRootRelToFieldProjection.put(join, projection);
                    }
                    bb.setRoot(join, false);
                }
                final RexNode rex =
                        bb.register(
                                converted.r,
                                converted.outerJoin ? JoinRelType.LEFT : JoinRelType.INNER,
                                leftKeys);

                RelOptUtil.Logic logic = subQuery.logic;
                switch (logic) {
                    case TRUE_FALSE_UNKNOWN:
                    case UNKNOWN_AS_TRUE:
                        if (!converted.indicator) {
                            logic = RelOptUtil.Logic.TRUE_FALSE;
                        }
                        break;
                    default:
                        break;
                }
                subQuery.expr = translateIn(logic, bb.root, rex);
                if (notIn) {
                    subQuery.expr = rexBuilder.makeCall(SqlStdOperatorTable.NOT, subQuery.expr);
                }
                return;

            case EXISTS:
                // "select from emp where exists (select a from T)"
                //
                // is converted to the following if the sub-query is correlated:
                //
                // "select from emp left outer join (select AGG_TRUE() as indicator
                // from T group by corr_var) q where q.indicator is true"
                //
                // If there is no correlation, the expression is replaced with a
                // boolean indicating whether the sub-query returned 0 or >= 1 row.
                if (!config.isExpand()) {
                    return;
                }
                call = (SqlBasicCall) subQuery.node;
                query = call.operand(0);
                final SqlValidatorScope seekScope =
                        (query instanceof SqlSelect)
                                ? validator().getSelectScope((SqlSelect) query)
                                : validator().getEmptyScope();
                final Blackboard seekBb = createBlackboard(seekScope, null, false);
                final RelNode seekRel = convertQueryOrInList(seekBb, query, null);
                requireNonNull(seekRel, () -> "seekRel is null for query " + query);
                // An EXIST sub-query whose inner child guaranteed never empty
                // (e.g. an Aggregate with no grouping columns or non-empty Values
                // node) should be simplified to a Boolean constant expression.
                final RelMetadataQuery mq = seekRel.getCluster().getMetadataQuery();
                if (RelMdUtil.isRelDefinitelyNotEmpty(mq, seekRel)) {
                    subQuery.expr = rexBuilder.makeLiteral(true);
                    return;
                }
                converted =
                        RelOptUtil.createExistsPlan(
                                seekRel,
                                RelOptUtil.SubQueryType.EXISTS,
                                subQuery.logic,
                                true,
                                relBuilder);
                assert !converted.indicator;
                if (convertNonCorrelatedSubQuery(subQuery, bb, converted.r, true)) {
                    return;
                }
                subQuery.expr = bb.register(converted.r, JoinRelType.LEFT);
                return;
            case UNIQUE:
                return;
            case SCALAR_QUERY:
                // Convert the sub-query.  If it's non-correlated, convert it
                // to a constant expression.
                if (!config.isExpand()) {
                    return;
                }
                call = (SqlBasicCall) subQuery.node;
                query = call.operand(0);
                converted =
                        convertExists(
                                query, RelOptUtil.SubQueryType.SCALAR, subQuery.logic, true, null);
                assert !converted.indicator;
                if (convertNonCorrelatedSubQuery(subQuery, bb, converted.r, false)) {
                    return;
                }
                rel = convertToSingleValueSubq(query, converted.r);
                subQuery.expr = bb.register(rel, JoinRelType.LEFT);
                return;

            case SELECT:
                // This is used when converting multiset queries:
                //
                // select * from unnest(select multiset[deptno] from emps);
                //
                converted =
                        convertExists(
                                subQuery.node,
                                RelOptUtil.SubQueryType.SCALAR,
                                subQuery.logic,
                                true,
                                null);
                assert !converted.indicator;
                subQuery.expr = bb.register(converted.r, JoinRelType.LEFT);

                // This is used when converting window table functions:
                //
                // select * from table(tumble(table emps, descriptor(deptno), interval '3' DAY))
                //
                bb.cursors.add(converted.r);
                return;
            case SET_SEMANTICS_TABLE:
                // ----- FLINK MODIFICATION BEGIN -----
                // We always expand the SET_SEMANTICS_TABLE due to CALCITE-6204 and to
                // reuse some subsequent processing and optimization logic.
                // if (!config.isExpand()) {
                //     return;
                // }
                // ----- FLINK MODIFICATION END -----
                substituteSubQueryOfSetSemanticsInputTable(bb, subQuery);
                return;
            default:
                throw new AssertionError("unexpected kind of sub-query: " + subQuery.node);
        }
    }

    private void substituteSubQueryOfSetSemanticsInputTable(Blackboard bb, SubQuery subQuery) {
        SqlBasicCall call;
        SqlNode query;
        call = (SqlBasicCall) subQuery.node;
        query = call.operand(0);

        // ----- FLINK MODIFICATION BEGIN -----

        // In Flink, exchange nodes do not appear in the logical phase. Instead,
        // exchanges are added based on traits during the physical phase. The partition keys
        // and order keys will be recorded using a custom RexCall when converting the
        // SqlCall of SqlKind.SET_SEMANTICS_TABLE.
        // See FlinkConvertletTable#convertTableArgs

        final RelNode inputOfSetSemanticsTable =
                convertQueryRecursive(query, false, null).project();
        relBuilder.push(inputOfSetSemanticsTable);

        // final SqlValidatorScope innerTableScope =
        //        (query instanceof SqlSelect) ? validator().getSelectScope((SqlSelect) query) :
        // null;
        // final Blackboard setSemanticsTableBb = createBlackboard(innerTableScope, null, false);
        // final RelNode inputOfSetSemanticsTable =
        //         convertQueryRecursive(query, false, null).project();
        // relBuilder.push(inputOfSetSemanticsTable);
        // requireNonNull(inputOfSetSemanticsTable, () -> "input RelNode is null for query " +
        // query);
        // SqlNodeList partitionList = call.operand(1);
        // final ImmutableBitSet partitionKeys =
        //         buildPartitionKeys(setSemanticsTableBb, partitionList);
        // For set semantics table, distribution is singleton if does not specify
        // partition keys
        // RelDistribution distribution =
        //         partitionKeys.isEmpty()
        //                 ? RelDistributions.SINGLETON
        //               : RelDistributions.hash(partitionKeys.asList());
        // ORDER BY
        // final SqlNodeList orderList = call.operand(2);
        // final RelCollation orders = buildCollation(setSemanticsTableBb, orderList);
        // if (orderList.isEmpty()) {
        //     relBuilder.exchange(distribution);
        // } else {
        //     relBuilder.sortExchange(distribution, orders);
        // }

        // ----- FLINK MODIFICATION END -----

        RelNode tableRel = relBuilder.build();
        subQuery.expr = bb.register(tableRel, JoinRelType.LEFT);
        // This is used when converting window table functions:
        //
        // select * from table(tumble(table emps, descriptor(deptno),
        // interval '3' DAY))
        //
        bb.cursors.add(tableRel);
    }

    private ImmutableBitSet buildPartitionKeys(Blackboard bb, SqlNodeList partitionList) {
        final ImmutableBitSet.Builder partitionKeys = ImmutableBitSet.builder();
        for (SqlNode partition : partitionList) {
            validator().deriveType(bb.scope, partition);
            RexNode e = bb.convertExpression(partition);
            partitionKeys.set(parseFieldIdx(e));
        }
        return partitionKeys.build();
    }

    /**
     * Note: The ORDER BY clause for input table parameter differs from the ORDER BY clause in some
     * other contexts in that only columns may be sorted (not arbitrary expressions).
     *
     * @param bb Scope within which to resolve identifiers
     * @param orderList Order by clause, may be null
     * @return ordering of input table
     */
    private RelCollation buildCollation(Blackboard bb, SqlNodeList orderList) {
        final List<RelFieldCollation> orderKeys = new ArrayList<>();
        for (SqlNode orderItem : orderList) {
            orderKeys.add(
                    convertOrderItem(
                            bb,
                            orderItem,
                            RelFieldCollation.Direction.ASCENDING,
                            RelFieldCollation.NullDirection.UNSPECIFIED));
        }
        return cluster.traitSet().canonize(RelCollations.of(orderKeys));
    }

    private RelFieldCollation convertOrderItem(
            Blackboard bb,
            SqlNode orderItem,
            RelFieldCollation.Direction direction,
            RelFieldCollation.NullDirection nullDirection) {
        switch (orderItem.getKind()) {
            case DESCENDING:
                return convertOrderItem(
                        bb,
                        ((SqlCall) orderItem).operand(0),
                        RelFieldCollation.Direction.DESCENDING,
                        nullDirection);
            case NULLS_FIRST:
                return convertOrderItem(
                        bb,
                        ((SqlCall) orderItem).operand(0),
                        direction,
                        RelFieldCollation.NullDirection.FIRST);
            case NULLS_LAST:
                return convertOrderItem(
                        bb,
                        ((SqlCall) orderItem).operand(0),
                        direction,
                        RelFieldCollation.NullDirection.LAST);
            default:
                break;
        }

        switch (nullDirection) {
            case UNSPECIFIED:
                nullDirection =
                        validator().config().defaultNullCollation().last(desc(direction))
                                ? RelFieldCollation.NullDirection.LAST
                                : RelFieldCollation.NullDirection.FIRST;
                break;
            default:
                break;
        }

        RexNode e = bb.convertExpression(orderItem);
        return new RelFieldCollation(parseFieldIdx(e), direction, nullDirection);
    }

    private static int parseFieldIdx(RexNode e) {
        switch (e.getKind()) {
            case FIELD_ACCESS:
                final RexFieldAccess f = (RexFieldAccess) e;
                return f.getField().getIndex();
            case INPUT_REF:
                final RexInputRef ref = (RexInputRef) e;
                return ref.getIndex();
            default:
                throw new AssertionError();
        }
    }

    private RexNode translateIn(RelOptUtil.Logic logic, @Nullable RelNode root, final RexNode rex) {
        switch (logic) {
            case TRUE:
                return rexBuilder.makeLiteral(true);

            case TRUE_FALSE:
            case UNKNOWN_AS_FALSE:
                assert rex instanceof RexRangeRef;
                final int fieldCount = rex.getType().getFieldCount();
                RexNode rexNode = rexBuilder.makeFieldAccess(rex, fieldCount - 1);
                rexNode = rexBuilder.makeCall(SqlStdOperatorTable.IS_TRUE, rexNode);

                // Then append the IS NOT NULL(leftKeysForIn).
                //
                // RexRangeRef contains the following fields:
                //   leftKeysForIn,
                //   rightKeysForIn (the original sub-query select list),
                //   nullIndicator
                //
                // The first two lists contain the same number of fields.
                final int k = (fieldCount - 1) / 2;
                ImmutableList.Builder<RexNode> rexNodeBuilder = ImmutableList.builder();
                rexNodeBuilder.add(rexNode);
                for (int i = 0; i < k; i++) {
                    rexNodeBuilder.add(
                            rexBuilder.makeCall(
                                    SqlStdOperatorTable.IS_NOT_NULL,
                                    rexBuilder.makeFieldAccess(rex, i)));
                }
                rexNode =
                        rexBuilder.makeCall(
                                rexNode.getType(),
                                SqlStdOperatorTable.AND,
                                RexUtil.flatten(rexNodeBuilder.build(), SqlStdOperatorTable.AND));
                return rexNode;

            case TRUE_FALSE_UNKNOWN:
            case UNKNOWN_AS_TRUE:
                // select e.deptno,
                //   case
                //   when ct.c = 0 then false
                //   when dt.i is not null then true
                //   when e.deptno is null then null
                //   when ct.ck < ct.c then null
                //   else false
                //   end
                // from e
                // cross join (select count(*) as c, count(deptno) as ck from v) as ct
                // left join (select distinct deptno, true as i from v) as dt
                //   on e.deptno = dt.deptno
                // Either join is a Correlate when the sub-query is correlated.
                final BiRel join = (BiRel) requireNonNull(root, "root");
                final Project left = (Project) join.getLeft();
                final RelNode leftLeft = ((BiRel) left.getInput()).getLeft();
                final int leftLeftCount = leftLeft.getRowType().getFieldCount();
                final RelDataType longType = typeFactory.createSqlType(SqlTypeName.BIGINT);
                final RexNode cRef = rexBuilder.makeInputRef(root, leftLeftCount);
                final RexNode ckRef = rexBuilder.makeInputRef(root, leftLeftCount + 1);
                final RexNode iRef =
                        rexBuilder.makeInputRef(root, root.getRowType().getFieldCount() - 1);

                final RexLiteral zero = rexBuilder.makeExactLiteral(BigDecimal.ZERO, longType);
                final RexLiteral trueLiteral = rexBuilder.makeLiteral(true);
                final RexLiteral falseLiteral = rexBuilder.makeLiteral(false);
                final RexNode unknownLiteral = rexBuilder.makeNullLiteral(trueLiteral.getType());

                final ImmutableList.Builder<RexNode> args = ImmutableList.builder();
                args.add(
                        rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, cRef, zero),
                        falseLiteral,
                        rexBuilder.makeCall(SqlStdOperatorTable.IS_NOT_NULL, iRef),
                        trueLiteral);
                // Take the IN keys from rex rather than from the join condition,
                // because a Correlate has no condition. rex has the layout described
                // in TRUE_FALSE.
                final int keyCount = (rex.getType().getFieldCount() - 1) / 2;
                for (int i = 0; i < keyCount; i++) {
                    args.add(
                            rexBuilder.makeCall(
                                    SqlStdOperatorTable.IS_NULL,
                                    rexBuilder.makeFieldAccess(rex, i)),
                            unknownLiteral);
                }
                args.add(
                        rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN, ckRef, cRef),
                        unknownLiteral,
                        falseLiteral);

                return rexBuilder.makeCall(SqlStdOperatorTable.CASE, args.build());

            default:
                throw new AssertionError(logic);
        }
    }

    /**
     * Determines if a sub-query is non-correlated and if so, converts it to a constant.
     *
     * @param subQuery the call that references the sub-query
     * @param bb blackboard used to convert the sub-query
     * @param converted RelNode tree corresponding to the sub-query
     * @param isExists true if the sub-query is part of an EXISTS expression
     * @return Whether the sub-query can be converted to a constant
     */
    private boolean convertNonCorrelatedSubQuery(
            SubQuery subQuery, Blackboard bb, RelNode converted, boolean isExists) {
        SqlCall call = (SqlBasicCall) subQuery.node;
        if (subQueryConverter.canConvertSubQuery() && isSubQueryNonCorrelated(converted, bb)) {
            // First check if the sub-query has already been converted
            // because it's a nested sub-query.  If so, don't re-evaluate
            // it again.
            RexNode constExpr = mapConvertedNonCorrSubqs.get(call);
            if (constExpr == null) {
                constExpr =
                        subQueryConverter.convertSubQuery(call, this, isExists, config.isExplain());
            }
            if (constExpr != null) {
                subQuery.expr = constExpr;
                mapConvertedNonCorrSubqs.put(call, constExpr);
                return true;
            }
        }
        return false;
    }

    /**
     * Converts the RelNode tree for a select statement to a select that produces a single value.
     *
     * @param query the query
     * @param plan the original RelNode tree corresponding to the statement
     * @return the converted RelNode tree
     */
    public RelNode convertToSingleValueSubq(SqlNode query, RelNode plan) {
        // Check whether query is guaranteed to produce a single value.
        if (query instanceof SqlSelect) {
            SqlSelect select = (SqlSelect) query;
            SqlNodeList selectList = select.getSelectList();
            SqlNodeList groupList = select.getGroup();

            if (selectList.size() == 1 && (groupList == null || groupList.isEmpty())) {
                SqlNode selectExpr = selectList.get(0);
                if (selectExpr instanceof SqlCall) {
                    SqlCall selectExprCall = (SqlCall) selectExpr;
                    if (Util.isSingleValue(selectExprCall)) {
                        return plan;
                    }
                }

                // If there is a limit with 0 or 1,
                // it is ensured to produce a single value
                SqlNode fetch = select.getFetch();
                if (fetch instanceof SqlNumericLiteral) {
                    long value = ((SqlNumericLiteral) fetch).getValueAs(Long.class);
                    if (value < 2) {
                        return plan;
                    }
                }
            }
        } else if (query instanceof SqlCall) {
            // If the query is (values ...),
            // it is necessary to look into the operands to determine
            // whether SingleValueAgg is necessary
            SqlCall exprCall = (SqlCall) query;
            if (exprCall.getOperator() instanceof SqlValuesOperator
                    && Util.isSingleValue(exprCall)) {
                return plan;
            }
        }

        // If not, project SingleValueAgg
        return RelOptUtil.createSingleValueAggRel(cluster, plan);
    }

    /**
     * Converts "x IN (1, 2, ...)" to "x=1 OR x=2 OR ...".
     *
     * @param leftKeys LHS
     * @param valuesList RHS
     * @param op The operator (IN, NOT IN, &gt; SOME, ...)
     * @return converted expression
     */
    private @Nullable RexNode convertInToOr(
            final Blackboard bb,
            final List<SqlNode> leftKeys,
            SqlNodeList valuesList,
            SqlInOperator op) {
        final List<RexNode> comparisons = new ArrayList<>();
        for (SqlNode rightVals : valuesList) {
            final SqlOperator comparisonOp;
            if (op instanceof SqlQuantifyOperator) {
                comparisonOp =
                        RelOptUtil.op(
                                ((SqlQuantifyOperator) op).comparisonKind,
                                SqlStdOperatorTable.EQUALS);
            } else {
                comparisonOp = SqlStdOperatorTable.EQUALS;
            }
            RexNode rexComparison;
            if (leftKeys.size() == 1) {
                SqlCall sqlCall =
                        comparisonOp.createCall(
                                rightVals.getParserPosition(), leftKeys.get(0), rightVals);
                rexComparison = ensureComparisonTypes(bb.convertExpression(sqlCall));
            } else {
                assert rightVals instanceof SqlCall;
                final SqlBasicCall call = (SqlBasicCall) rightVals;
                assert (call.getOperator() instanceof SqlRowOperator)
                        && call.operandCount() == leftKeys.size();
                rexComparison =
                        RexUtil.composeConjunction(
                                rexBuilder,
                                transform(
                                        Pair.zip(leftKeys, call.getOperandList()),
                                        pair ->
                                                ensureComparisonTypes(
                                                        bb.convertExpression(
                                                                comparisonOp.createCall(
                                                                        rightVals
                                                                                .getParserPosition(),
                                                                        pair.left,
                                                                        pair.right)))));
            }
            comparisons.add(rexComparison);
        }

        switch (op.kind) {
            case ALL:
                return RexUtil.composeConjunction(rexBuilder, comparisons, true);
            case NOT_IN:
                if (comparisons.stream().allMatch(c -> c.getKind() == SqlKind.EQUALS)) {
                    final List<RexNode> notEqualsComparisons =
                            Util.transform(
                                    comparisons,
                                    c ->
                                            rexBuilder.makeCall(
                                                    SqlStdOperatorTable.NOT_EQUALS,
                                                    ((RexCall) c).getOperands()));
                    return RexUtil.composeConjunction(rexBuilder, notEqualsComparisons, false);
                }
                return rexBuilder.makeCall(
                        SqlStdOperatorTable.NOT,
                        RexUtil.composeDisjunction(rexBuilder, comparisons));
            case IN:
            case SOME:
                return RexUtil.composeDisjunction(rexBuilder, comparisons, true);
            default:
                throw new AssertionError();
        }
    }

    /**
     * Ensures that a comparison expression has matching operand types. If the operands have
     * different type names, casts the right operand to match the left operand's type. This handles
     * the case where type coercion is disabled and the IN-to-OR expansion produces comparisons with
     * mismatched types (e.g., DATE = CHAR).
     */
    private RexNode ensureComparisonTypes(RexNode node) {
        if (validator != null && validator.config().typeCoercionEnabled()) {
            return node;
        }
        if (node instanceof RexCall) {
            final RexCall call = (RexCall) node;
            if (call.operands.size() == 2) {
                final RexNode left = call.operands.get(0);
                final RexNode right = call.operands.get(1);
                if (left.getType().getSqlTypeName() != right.getType().getSqlTypeName()) {
                    final RexNode castRight = rexBuilder.ensureType(left.getType(), right, true);
                    return rexBuilder.makeCall(call.getOperator(), left, castRight);
                }
            }
        }
        return node;
    }

    /**
     * Converts a {@link SqlNodeList} (for example an IN-list or VALUES list) into a relational
     * expression and produces a Rex-level sub-query that references that relational expression.
     *
     * <p>For example, converts:
     *
     * <pre>{@code
     * select * from "scott".emp where sal > some (4000, 2000)
     * }</pre>
     *
     * to:
     *
     * <pre>{@code
     * select * from "scott".emp where sal > some (VALUES (4000), (2000))
     * }</pre>
     *
     * The SqlNodeList becomes a RexSubQuery then optimized by SubQueryRemoveRule.
     *
     * @param bb Blackboard containing the context
     * @param subQuery The SubQuery to populate with the converted expression
     * @param query The query node (expected to be a SqlNodeList)
     * @param leftKeyNode Left-hand operand of IN/SOME/ALL
     * @param targetRowType The target row type for the conversion
     * @param call The original SQL call
     */
    private void convertNodeListToSubQuery(
            Blackboard bb,
            SubQuery subQuery,
            SqlNode query,
            SqlNode leftKeyNode,
            RelDataType targetRowType,
            SqlCall call) {
        RelNode relNode = convertRowValues(bb, query, (SqlNodeList) query, false, targetRowType);
        final ImmutableList<RexNode> list = convertInKeys(bb, leftKeyNode);
        assert relNode != null;
        subQuery.expr = createSubquery(subQuery.node.getKind(), relNode, list, call);
    }

    /**
     * Converts the left-hand operand of IN/SOME/ALL to a list of expressions, one for each column
     * of the right-hand operand.
     *
     * <p>For a ROW constructor, the list contains its operands: for {@code (a, b) IN ((1, 2))} the
     * list is [a, b]. For any other operand of a ROW type, the list contains its fields, as in the
     * validator (see {@link SqlInOperator#deriveType}): if {@code r} has type {@code ROW(x INTEGER,
     * y INTEGER)}, for {@code r IN (ROW(1, 2))} the list is [r.x, r.y]. For any other operand, the
     * list contains only the operand.
     */
    private ImmutableList<RexNode> convertInKeys(Blackboard bb, SqlNode leftKeyNode) {
        if (leftKeyNode.getKind() == SqlKind.ROW) {
            return ((SqlCall) leftKeyNode)
                    .getOperandList().stream()
                            .map(bb::convertExpression)
                            .collect(toImmutableList());
        }
        final RexNode key = bb.convertExpression(leftKeyNode);
        if (!key.getType().isStruct()) {
            return ImmutableList.of(key);
        }
        return key.getType().getFieldList().stream()
                .map(field -> rexBuilder.makeFieldAccess(key, field.getIndex()))
                .collect(toImmutableList());
    }

    /**
     * Gets the list size threshold under which {@link #convertInToOr} is used. Lists of this size
     * or greater will instead be converted to use a join against an inline table ({@link
     * org.apache.calcite.rel.logical.LogicalValues}) rather than a predicate. A threshold of 0
     * forces usage of an inline table in all cases; a threshold of Integer.MAX_VALUE forces usage
     * of OR in all cases
     *
     * @return threshold, default {@link #DEFAULT_IN_SUB_QUERY_THRESHOLD}
     */
    @Deprecated // to be removed before 2.0
    protected int getInSubqueryThreshold() {
        return config.getInSubQueryThreshold();
    }

    /**
     * Converts an EXISTS or IN predicate into a join. For EXISTS, the sub-query produces an
     * indicator variable, and the result is a relational expression which outer joins that
     * indicator to the original query. After performing the outer join, the condition will be TRUE
     * if the EXISTS condition holds, NULL otherwise.
     *
     * @param seek A query, for example 'select * from emp' or 'values (1,2,3)' or '('Foo', 34)'.
     * @param subQueryType Whether sub-query is IN, EXISTS or scalar
     * @param logic Whether the answer needs to be in full 3-valued logic (TRUE, FALSE, UNKNOWN)
     *     will be required, or whether we can accept an approximation (say representing UNKNOWN as
     *     FALSE)
     * @param notIn Whether the operation is NOT IN
     * @return join expression
     */
    private RelOptUtil.Exists convertExists(
            SqlNode seek,
            RelOptUtil.SubQueryType subQueryType,
            RelOptUtil.Logic logic,
            boolean notIn,
            @Nullable RelDataType targetDataType) {
        final SqlValidatorScope seekScope =
                (seek instanceof SqlSelect)
                        ? validator().getSelectScope((SqlSelect) seek)
                        : validator().getEmptyScope();
        final Blackboard seekBb = createBlackboard(seekScope, null, false);
        RelNode seekRel = convertQueryOrInList(seekBb, seek, targetDataType);
        requireNonNull(seekRel, () -> "seekRel is null for query " + seek);

        return RelOptUtil.createExistsPlan(seekRel, subQueryType, logic, notIn, relBuilder);
    }

    private @Nullable RelNode convertQueryOrInList(
            Blackboard bb, SqlNode seek, @Nullable RelDataType targetRowType) {
        // NOTE: Once we start accepting single-row queries as row constructors,
        // there will be an ambiguity here for a case like X IN ((SELECT Y FROM
        // Z)).  The SQL standard resolves the ambiguity by saying that a lone
        // select should be interpreted as a table expression, not a row
        // expression.  The semantic difference is that a table expression can
        // return multiple rows.
        if (seek instanceof SqlNodeList) {
            return convertRowValues(bb, seek, (SqlNodeList) seek, false, targetRowType);
        } else {
            return convertQueryRecursive(seek, false, null).project();
        }
    }

    private @Nullable RelNode convertRowValues(
            Blackboard bb,
            SqlNode rowList,
            Collection<SqlNode> rows,
            boolean allowLiteralsOnly,
            @Nullable RelDataType targetRowType) {
        // NOTE jvs 30-Apr-2006: We combine all rows consisting entirely of
        // literals into a single LogicalValues; this gives the optimizer a smaller
        // input tree.  For everything else (computed expressions, row
        // sub-queries), we union each row in as a projection on top of a
        // LogicalOneRow.

        final ImmutableList.Builder<ImmutableList<RexLiteral>> tupleList = ImmutableList.builder();
        final RelDataType listType = validator().getValidatedNodeType(rowList);
        RelDataType rowType = promoteToRowType(typeFactory, listType, null);
        if (targetRowType != null) {
            rowType = keepSourceTypeAndTargetNullability(targetRowType, rowType, typeFactory);
        }
        final List<RelNode> unionInputs = new ArrayList<>();
        for (SqlNode node : rows) {
            SqlBasicCall call;
            if (isRowConstructor(node)) {
                call = (SqlBasicCall) node;
                ImmutableList.Builder<RexLiteral> tuple = ImmutableList.builder();
                for (Ord<SqlNode> operand : Ord.zip(call.getOperandList())) {
                    RexLiteral rexLiteral =
                            convertLiteralInValuesList(operand.e, bb, rowType, operand.i);
                    if ((rexLiteral == null) && allowLiteralsOnly) {
                        return null;
                    }
                    if ((rexLiteral == null) || !config.isCreateValuesRel()) {
                        // fallback to convertRowConstructor
                        tuple = null;
                        break;
                    }
                    tuple.add(rexLiteral);
                }
                if (tuple != null) {
                    tupleList.add(tuple.build());
                    continue;
                }
            } else {
                RexLiteral rexLiteral = convertLiteralInValuesList(node, bb, rowType, 0);
                if ((rexLiteral != null) && config.isCreateValuesRel()) {
                    tupleList.add(ImmutableList.of(rexLiteral));
                    continue;
                } else {
                    if ((rexLiteral == null) && allowLiteralsOnly) {
                        return null;
                    }
                }

                // convert "1" to "row(1)"
                call = (SqlBasicCall) SqlStdOperatorTable.ROW.createCall(SqlParserPos.ZERO, node);
            }
            unionInputs.add(convertRowConstructor(bb, call));
        }
        LogicalValues values = LogicalValues.create(cluster, rowType, tupleList.build());
        RelNode resultRel;
        if (unionInputs.isEmpty()) {
            resultRel = values;
        } else {
            if (!values.getTuples().isEmpty()) {
                unionInputs.add(values);
            }
            resultRel = relBuilder.pushAll(unionInputs).union(true, unionInputs.size()).build();
        }
        leaves.put(resultRel, resultRel.getRowType().getFieldCount());
        return resultRel;
    }

    private @Nullable RexLiteral convertLiteralInValuesList(
            @Nullable SqlNode sqlNode, Blackboard bb, RelDataType rowType, int iField) {
        if (!(sqlNode instanceof SqlLiteral)) {
            return null;
        }
        RelDataTypeField field = rowType.getFieldList().get(iField);
        RelDataType type = field.getType();
        if (type.isStruct()) {
            // null literals for weird stuff like UDT's need
            // special handling during type flattening, so
            // don't use LogicalValues for those
            return null;
        }
        return convertLiteral((SqlLiteral) sqlNode, bb, type);
    }

    private RexLiteral convertLiteral(SqlLiteral sqlLiteral, Blackboard bb, RelDataType type) {
        RexNode literalExpr = exprConverter.convertLiteral(bb, sqlLiteral);

        if (!(literalExpr instanceof RexLiteral)) {
            assert literalExpr.isA(SqlKind.CAST);
            RexNode child = ((RexCall) literalExpr).getOperands().get(0);
            assert RexLiteral.isNullLiteral(child);

            // NOTE jvs 22-Nov-2006:  we preserve type info
            // in LogicalValues digest, so it's OK to lose it here
            return (RexLiteral) child;
        }

        RexLiteral literal = (RexLiteral) literalExpr;
        Comparable<?> value = literal.getValue();

        if (value != null && isExactNumeric(type) && hasScale(type)) {
            BigDecimal roundedValue =
                    NumberUtil.rescaleBigDecimal(
                            requireNonNull(literal.getValueAs(BigDecimal.class)), type.getScale());
            return rexBuilder.makeExactLiteral(roundedValue, type);
        }

        if ((value instanceof NlsString) && (type.getSqlTypeName() == SqlTypeName.CHAR)) {
            // pad fixed character type
            NlsString unpadded = (NlsString) value;
            return rexBuilder.makeCharLiteral(
                    new NlsString(
                            Spaces.padRight(unpadded.getValue(), type.getPrecision()),
                            unpadded.getCharsetName(),
                            unpadded.getCollation()));
        }
        return literal;
    }

    private static boolean isRowConstructor(SqlNode node) {
        if (!(node.getKind() == SqlKind.ROW)) {
            return false;
        }
        SqlCall call = (SqlCall) node;
        return call.getOperator().getName().equalsIgnoreCase("row");
    }

    /**
     * Builds a list of all <code>IN</code> or <code>EXISTS</code> operators inside SQL parse tree.
     * Does not traverse inside queries.
     *
     * @param bb blackboard
     * @param node the SQL parse tree
     * @param logic Whether the answer needs to be in full 3-valued logic (TRUE, FALSE, UNKNOWN)
     *     will be required, or whether we can accept an approximation (say representing UNKNOWN as
     *     FALSE)
     * @param registerOnlyScalarSubQueries if set to true and the parse tree corresponds to a
     *     variation of a select node, only register it if it's a scalar sub-query
     */
    private void findSubQueries(
            Blackboard bb,
            SqlNode node,
            RelOptUtil.Logic logic,
            boolean registerOnlyScalarSubQueries) {
        // If node is structurally identical to one of the group-by,
        // then it is not a sub-query; it is a reference.
        if (bb.agg != null && bb.agg.lookupGroupExpr(node) != -1) {
            return;
        }
        final SqlKind kind = node.getKind();
        switch (kind) {
            // A lambda has its own scope, which is not part of the blackboard.
            case LAMBDA:
                return;
            case EXISTS:
            case UNIQUE:
            case SELECT:
            case MULTISET_QUERY_CONSTRUCTOR:
            case MULTISET_VALUE_CONSTRUCTOR:
            case ARRAY_QUERY_CONSTRUCTOR:
            case MAP_QUERY_CONSTRUCTOR:
            case CURSOR:
            case SET_SEMANTICS_TABLE:
            case SCALAR_QUERY:
                if (!registerOnlyScalarSubQueries || (kind == SqlKind.SCALAR_QUERY)) {
                    bb.registerSubQuery(node, RelOptUtil.Logic.TRUE_FALSE);
                }
                return;
            case IN:
                break;
            case NOT_IN:
            case NOT:
                logic = logic.negate();
                break;
            default:
                break;
        }
        if (node instanceof SqlCall) {
            switch (kind) {
                // Do no change logic for AND, IN and NOT IN expressions;
                // but do change logic for OR, NOT and others;
                // EXISTS was handled already.
                case AND:
                case IN:
                case NOT_IN:
                    break;
                default:
                    logic = RelOptUtil.Logic.TRUE_FALSE_UNKNOWN;
                    break;
            }
            for (SqlNode operand : ((SqlCall) node).getOperandList()) {
                if (operand != null) {
                    // In the case of an IN expression, locate scalar
                    // sub-queries so we can convert them to constants
                    findSubQueries(
                            bb,
                            operand,
                            logic,
                            kind == SqlKind.IN
                                    || kind == SqlKind.NOT_IN
                                    || kind == SqlKind.SOME
                                    || kind == SqlKind.ALL
                                    || registerOnlyScalarSubQueries);
                }
            }
        } else if (node instanceof SqlNodeList) {
            for (SqlNode child : (SqlNodeList) node) {
                findSubQueries(
                        bb,
                        child,
                        logic,
                        kind == SqlKind.IN
                                || kind == SqlKind.NOT_IN
                                || kind == SqlKind.SOME
                                || kind == SqlKind.ALL
                                || registerOnlyScalarSubQueries);
            }
        }

        // Now that we've located any scalar sub-queries inside the IN
        // expression, register the IN expression itself.  We need to
        // register the scalar sub-queries first so they can be converted
        // before the IN expression is converted.
        switch (kind) {
            case IN:
            case NOT_IN:
            case SOME:
            case ALL:
                switch (logic) {
                    case TRUE_FALSE_UNKNOWN:
                        RelDataType type = validator().getValidatedNodeTypeIfKnown(node);
                        if (type == null) {
                            // The node might not be validated if we still don't know type of the
                            // node.
                            // Therefore return directly.
                            return;
                        } else {
                            break;
                        }
                    case UNKNOWN_AS_FALSE:
                        logic = RelOptUtil.Logic.TRUE;
                        break;
                    default:
                        break;
                }
                if (node instanceof SqlBasicCall
                        && ((SqlCall) node).getOperator() instanceof SqlQuantifyOperator
                        && ((SqlQuantifyOperator) ((SqlCall) node).getOperator())
                                        .tryDeriveTypeForCollection(
                                                bb.getValidator(), bb.scope, (SqlCall) node)
                                != null) {
                    findSubQueries(
                            bb, ((SqlCall) node).operand(0), logic, registerOnlyScalarSubQueries);
                    findSubQueries(
                            bb, ((SqlCall) node).operand(1), logic, registerOnlyScalarSubQueries);
                    break;
                }
                bb.registerSubQuery(node, logic);
                break;
            default:
                break;
        }
    }

    /**
     * Converts an expression from {@link SqlNode} to {@link RexNode} format.
     *
     * @param node Expression to translate
     * @return Converted expression
     */
    public RexNode convertExpression(SqlNode node) {
        Map<String, RelDataType> nameToTypeMap = Collections.emptyMap();
        final ParameterScope scope =
                new ParameterScope((SqlValidatorImpl) validator(), nameToTypeMap);
        final Blackboard bb = createBlackboard(scope, null, false);
        replaceSubQueries(bb, node, RelOptUtil.Logic.TRUE_FALSE_UNKNOWN);
        return bb.convertExpression(node);
    }

    /**
     * Converts an expression from {@link SqlNode} to {@link RexNode} format, mapping identifier
     * references to predefined expressions.
     *
     * @param node Expression to translate
     * @param nameToNodeMap map from String to {@link RexNode}; when an {@link SqlIdentifier} is
     *     encountered, it is used as a key and translated to the corresponding value from this map
     * @return Converted expression
     */
    public RexNode convertExpression(SqlNode node, Map<String, RexNode> nameToNodeMap) {
        final Map<String, RelDataType> nameToTypeMap = new HashMap<>();
        for (Map.Entry<String, RexNode> entry : nameToNodeMap.entrySet()) {
            nameToTypeMap.put(entry.getKey(), entry.getValue().getType());
        }
        final ParameterScope scope =
                new ParameterScope((SqlValidatorImpl) validator(), nameToTypeMap);
        final Blackboard bb = createBlackboard(scope, nameToNodeMap, false);
        replaceSubQueries(bb, node, RelOptUtil.Logic.TRUE_FALSE_UNKNOWN);
        return bb.convertExpression(node);
    }

    /**
     * Converts a non-standard expression.
     *
     * <p>This method is an extension-point that derived classes can override. If this method
     * returns a null result, the normal expression translation process will proceed. The default
     * implementation always returns null.
     *
     * @param node Expression
     * @param bb Blackboard
     * @return null to proceed with the usual expression translation process
     */
    protected @Nullable RexNode convertExtendedExpression(SqlNode node, Blackboard bb) {
        // ----- FLINK MODIFICATION BEGIN -----
        if (node.getKind() == SqlKind.DESCRIPTOR) {
            final SqlCall call = (SqlCall) node;
            // Similar to AS operator, we store string literals.
            // Storing their data types is future work.
            return rexBuilder.makeCall(
                    rexBuilder.getTypeFactory().createSqlType(SqlTypeName.COLUMN_LIST),
                    call.getOperator(),
                    call.getOperandList().stream()
                            .map(
                                    operand -> {
                                        if (!(operand instanceof SqlIdentifier)
                                                || !((SqlIdentifier) operand).isSimple()) {
                                            throw SqlUtil.newContextException(
                                                    operand.getParserPosition(),
                                                    RESOURCE.aliasMustBeSimpleIdentifier());
                                        }
                                        return rexBuilder.makeLiteral(
                                                ((SqlIdentifier) operand).getSimple());
                                    })
                            .collect(Collectors.toList()));
        }
        // ----- FLINK MODIFICATION END -----
        return null;
    }

    /**
     * Converts a lambda expression to a RexNode.
     *
     * @param bb Blackboard
     * @param node Lambda expression
     * @return Relational expression
     */
    private RexNode convertLambda(Blackboard bb, SqlNode node) {
        final SqlLambda call = (SqlLambda) node;
        final SqlLambdaScope scope = (SqlLambdaScope) validator().getLambdaScope(call);

        final Map<String, RexNode> nameToNodeMap = new HashMap<>();
        // For nested lambdas, inherit the parent blackboard's nameToNodeMap so that
        // the inner lambda can resolve references to outer lambda parameters.
        // e.g., in x -> EXISTS(arr, y -> x + y = 4), the inner lambda's blackboard
        // needs access to "X" from the outer lambda's nameToNodeMap.
        final int parameterCount = call.getParameters().size();
        if (bb.nameToNodeMap != null) {
            for (Map.Entry<String, RexNode> entry : bb.nameToNodeMap.entrySet()) {
                RexNode value = entry.getValue();
                if (value instanceof RexLambdaRef) {
                    final RexLambdaRef ref = (RexLambdaRef) value;
                    value =
                            new RexLambdaRef(
                                    ref.getIndex() + parameterCount, ref.getName(), ref.getType());
                }
                nameToNodeMap.put(entry.getKey(), value);
            }
        }
        final List<RexLambdaRef> parameters = new ArrayList<>(scope.getParameterTypes().size());
        final Map<String, RelDataType> parameterTypes = scope.getParameterTypes();

        int i = 0;
        for (SqlNode p : call.getParameters()) {
            final String name = p.toString();
            final RexLambdaRef parameter =
                    new RexLambdaRef(i, name, requireNonNull(parameterTypes.get(name)));
            parameters.add(parameter);
            nameToNodeMap.put(name, parameter);
            i++;
        }

        final Blackboard lambdaBb = createBlackboard(scope, nameToNodeMap, false);
        lambdaBb.setRoot(castNonNull(bb.inputs), bb.root, false);
        lambdaBb.inputScope = bb.inputScope;
        // In an aggregate query, a GROUP BY expression in the lambda reads the
        // Aggregate result
        lambdaBb.agg = bb.agg;
        replaceSubQueries(lambdaBb, call.getExpression(), RelOptUtil.Logic.TRUE_FALSE_UNKNOWN);
        final RexNode expr = lambdaBb.convertExpression(call.getExpression());
        return rexBuilder.makeLambdaCall(expr, parameters);
    }

    private RexNode convertOver(Blackboard bb, SqlNode node) {
        SqlCall call = (SqlCall) node;
        bb.getValidator().deriveType(bb.scope, call);
        SqlCall aggCall = call.operand(0);
        SqlNode filter = null;
        if (aggCall.getKind() == SqlKind.FILTER) {
            filter = aggCall.operand(1);
            aggCall = aggCall.operand(0);
        }
        boolean ignoreNulls = false;
        switch (aggCall.getKind()) {
            case IGNORE_NULLS:
                ignoreNulls = true;
            // fall through
            case RESPECT_NULLS:
                aggCall = aggCall.operand(0);
                break;
            default:
                break;
        }
        // "agg WITHIN GROUP (ORDER BY ...) OVER (...)": the WITHIN GROUP sort key
        // (used by inverse distribution functions such as PERCENTILE_CONT/DISC) is
        // carried as the window's ORDER BY. Oracle forbids ORDER BY inside the OVER
        // clause for these functions, so the window's own order list is empty here.
        SqlNodeList groupOrderList = null;
        if (aggCall.getKind() == SqlKind.WITHIN_GROUP) {
            groupOrderList = aggCall.operand(1);
            aggCall = aggCall.operand(0);
        }
        if (filter != null) {
            final SqlOperator op = aggCall.getOperator();
            if (op instanceof SqlAggFunction && !((SqlAggFunction) op).requiresOver()) {
                // FILTER on a windowed aggregate can be implemented by wrapping the
                // aggregate arguments in CASE expressions, because true aggregates
                // ignore NULL inputs. This does not work for window value functions
                // (FIRST_VALUE, LAST_VALUE, NTH_VALUE, LEAD, LAG, etc.) which do not
                // ignore NULL inputs.
                aggCall = applyFilterToAggArgs(aggCall, filter);
                bb.getValidator().deriveType(bb.scope, aggCall);
            } else {
                throw new UnsupportedOperationException(
                        "FILTER clause is not supported for window function " + op.getName());
            }
        }

        SqlNode windowOrRef = call.operand(1);
        final SqlWindow window = validator().resolveWindow(windowOrRef, bb.scope);

        SqlNode sqlLowerBound = window.getLowerBound();
        SqlNode sqlUpperBound = window.getUpperBound();
        boolean rows = window.isRows();
        // For "agg WITHIN GROUP (ORDER BY ...) OVER (...)", the sort key comes from
        // the WITHIN GROUP clause rather than the window's own (empty) ORDER BY.
        SqlNodeList orderList = groupOrderList != null ? groupOrderList : window.getOrderList();

        if (groupOrderList != null) {
            // For "agg WITHIN GROUP (ORDER BY ...) OVER (...)", the sort key orders
            // the aggregate's input but does not restrict the window frame: the
            // aggregate is computed over the whole partition and broadcast to every
            // row (matching Oracle). Force a full-partition frame so that framing
            // aggregates such as LISTAGG do not accumulate row by row.
            sqlLowerBound = SqlWindow.createUnboundedPreceding(SqlParserPos.ZERO);
            sqlUpperBound = SqlWindow.createUnboundedFollowing(SqlParserPos.ZERO);
        } else if (!aggCall.getOperator().allowsFraming()) {
            // If the operator does not allow framing, bracketing is implicitly
            // everything up to the current row.
            sqlLowerBound = SqlWindow.createUnboundedPreceding(SqlParserPos.ZERO);
            sqlUpperBound = SqlWindow.createCurrentRow(SqlParserPos.ZERO);
            if (aggCall.getKind() == SqlKind.ROW_NUMBER) {
                // ROW_NUMBER() expects specific kind of framing.
                rows = true;
            }
        } else if (orderList.isEmpty() && !rows) {
            // In RANGE without ORDER BY, all rows are equivalent, so bracketing has
            // no effect.
            sqlLowerBound = SqlWindow.createUnboundedPreceding(SqlParserPos.ZERO);
            sqlUpperBound = SqlWindow.createUnboundedFollowing(SqlParserPos.ZERO);
        } else if (sqlLowerBound == null && sqlUpperBound == null) {
            sqlLowerBound = SqlWindow.createUnboundedPreceding(SqlParserPos.ZERO);
            sqlUpperBound = SqlWindow.createCurrentRow(SqlParserPos.ZERO);
        } else if (sqlUpperBound == null) {
            sqlUpperBound = SqlWindow.createCurrentRow(SqlParserPos.ZERO);
        } else if (sqlLowerBound == null) {
            sqlLowerBound = SqlWindow.createCurrentRow(SqlParserPos.ZERO);
        }
        final SqlNodeList partitionList = window.getPartitionList();
        final ImmutableList.Builder<RexNode> partitionKeys = ImmutableList.builder();
        for (SqlNode partition : partitionList) {
            validator().deriveType(bb.scope, partition);
            partitionKeys.add(bb.convertExpression(partition));
        }
        final RexNode lowerBound =
                bb.convertExpression(requireNonNull(sqlLowerBound, "sqlLowerBound"));
        final RexNode upperBound =
                bb.convertExpression(requireNonNull(sqlUpperBound, "sqlUpperBound"));
        if (orderList.isEmpty() && !rows) {
            // A logical range requires an ORDER BY clause. Use the implicit
            // ordering of this relation. There must be one, otherwise it would
            // have failed validation.
            orderList = bb.scope.getOrderList();
            if (orderList == null) {
                throw new AssertionError("Relation should have sort key for implicit ORDER BY");
            }
        }
        final RexWindowExclusion exclude = RexWindowExclusion.create(window.getExclude());

        final ImmutableList.Builder<RexNode> orderKeys = ImmutableList.builder();
        for (SqlNode order : orderList) {
            orderKeys.add(
                    bb.convertSortExpression(
                            order,
                            RelFieldCollation.Direction.ASCENDING,
                            RelFieldCollation.NullDirection.UNSPECIFIED,
                            bb::sortToRex));
        }

        try {
            checkArgument(bb.window == null, "already in window agg mode");
            bb.window = window;
            RexNode rexAgg = exprConverter.convertCall(bb, aggCall);
            rexAgg =
                    rexBuilder.ensureType(
                            call.getParserPosition(),
                            validator().getValidatedNodeType(call),
                            rexAgg,
                            false);

            // Walk over the tree and apply 'over' to all agg functions. This is
            // necessary because the returned expression is not necessarily a call
            // to an agg function. For example, AVG(x) becomes SUM(x) / COUNT(x).

            final SqlLiteral q = aggCall.getFunctionQuantifier();
            final boolean isDistinct = q != null && q.getValue() == SqlSelectKeyword.DISTINCT;

            final RexShuttle visitor =
                    new HistogramShuttle(
                            partitionKeys.build(),
                            orderKeys.build(),
                            rows,
                            RexWindowBounds.create(sqlLowerBound, lowerBound),
                            RexWindowBounds.create(sqlUpperBound, upperBound),
                            exclude,
                            window.isAllowPartial(),
                            isDistinct,
                            ignoreNulls);
            return rexAgg.accept(visitor);
        } finally {
            bb.window = null;
        }
    }

    /**
     * Applies a FILTER clause to the arguments of an aggregate call by wrapping each argument in a
     * CASE expression. For example, {@code SUM(sal) FILTER (WHERE comm IS NOT NULL)} becomes {@code
     * SUM(CASE WHEN comm IS NOT NULL THEN sal END)}.
     *
     * <p>This transformation preserves the semantics of the FILTER clause for windowed aggregates:
     * rows that do not satisfy the filter contribute NULL and are ignored by the aggregate
     * function.
     */
    private static SqlCall applyFilterToAggArgs(SqlCall aggCall, SqlNode filter) {
        final SqlOperator op = aggCall.getOperator();
        final List<SqlNode> operands = aggCall.getOperandList();
        final SqlParserPos pos = aggCall.getParserPosition();
        final SqlLiteral quantifier = aggCall.getFunctionQuantifier();
        final List<SqlNode> newOperands = new ArrayList<>(operands.size());
        if (op == SqlStdOperatorTable.COUNT
                && operands.size() == 1
                && operands.get(0) instanceof SqlIdentifier
                && ((SqlIdentifier) operands.get(0)).isStar()) {
            // COUNT(*) FILTER (WHERE x) => COUNT(CASE WHEN x THEN 0 END)
            newOperands.add(
                    new SqlCase(
                            pos,
                            null,
                            SqlNodeList.of(filter),
                            SqlNodeList.of(SqlLiteral.createExactNumeric("0", pos)),
                            SqlLiteral.createNull(pos)));
        } else {
            for (SqlNode operand : operands) {
                if (operand instanceof SqlIdentifier && ((SqlIdentifier) operand).isStar()) {
                    newOperands.add(operand);
                } else {
                    newOperands.add(
                            new SqlCase(
                                    pos,
                                    null,
                                    SqlNodeList.of(filter),
                                    SqlNodeList.of(operand),
                                    SqlLiteral.createNull(pos)));
                }
            }
        }
        return op.createCall(quantifier, pos, newOperands);
    }

    protected void convertFrom(Blackboard bb, @Nullable SqlNode from) {
        convertFrom(bb, from, Collections.emptyList());
    }

    // ----- FLINK MODIFICATION BEGIN -----

    private boolean containsQueryHints = false;

    /**
     * To tell this converter that this SqlNode tree contains query hints and then a query block
     * alias will be attached to the root node of the query block.
     *
     * <p>The `containsQueryHints` is false default to be compatible with previous behavior and then
     * planner can reuse some node.
     *
     * <p>TODO At present, it is a relatively hacked way
     */
    public void containsQueryHints() {
        containsQueryHints = true;
    }

    // ----- FLINK MODIFICATION END -----

    /**
     * Converts a FROM clause into a relational expression.
     *
     * @param bb Scope within which to resolve identifiers
     * @param from FROM clause of a query. Examples include:
     *     <ul>
     *       <li>a single table ("SALES.EMP"),
     *       <li>an aliased table ("EMP AS E"),
     *       <li>a list of tables ("EMP, DEPT"),
     *       <li>an ANSI Join expression ("EMP JOIN DEPT ON EMP.DEPTNO = DEPT.DEPTNO"),
     *       <li>a VALUES clause ("VALUES ('Fred', 20)"),
     *       <li>a query ("(SELECT * FROM EMP WHERE GENDER = 'F')"),
     *       <li>or any combination of the above.
     *     </ul>
     *
     * @param fieldNames Field aliases, usually come from AS clause, or null
     */
    protected void convertFrom(
            Blackboard bb, @Nullable SqlNode from, @Nullable List<String> fieldNames) {
        if (from == null) {
            bb.setRoot(LogicalValues.createOneRow(cluster), false);
            return;
        }

        final SqlCall call;
        switch (from.getKind()) {
            case AS:
                call = (SqlCall) from;
                SqlNode firstOperand = call.operand(0);
                final List<String> fieldNameList =
                        call.operandCount() > 2
                                ? SqlIdentifier.simpleNames(Util.skip(call.getOperandList(), 2))
                                : null;
                convertFrom(bb, firstOperand, fieldNameList);

                // ----- FLINK MODIFICATION BEGIN -----

                // Add a query-block alias hint to distinguish different query levels
                // Due to Calcite will expand the whole SQL Rel Node tree that contains query block,
                // but sometimes the query block should be perceived such as query hint propagation.
                // TODO add query-block alias hint in SqlNode instead of here
                if (containsQueryHints) {
                    RelNode root = bb.root;

                    if (root instanceof Hintable) {
                        RelHint queryBlockAliasHint =
                                RelHint.builder(FlinkHints.HINT_ALIAS)
                                        .hintOption(call.operand(1).toString())
                                        .build();
                        RelNode newRoot =
                                ((Hintable) root)
                                        .attachHints(
                                                Collections.singletonList(queryBlockAliasHint));
                        boolean isLeaf = leaves.containsKey(root);
                        if (isLeaf) {
                            // remove old root node
                            leaves.remove(root);
                        }

                        bb.setRoot(newRoot, isLeaf);
                    }
                }

                // ----- FLINK MODIFICATION END -----
                return;

            case MATCH_RECOGNIZE:
                convertMatchRecognize(bb, (SqlMatchRecognize) from);
                return;

            case PIVOT:
                convertPivot(bb, (SqlPivot) from);
                return;

            case UNPIVOT:
                convertUnpivot(bb, (SqlUnpivot) from);
                return;

            case WITH_ITEM:
                convertFrom(bb, ((SqlWithItem) from).query);
                return;

            case WITH:
                convertFrom(bb, ((SqlWith) from).body);
                return;

            case TABLESAMPLE:
                final List<SqlNode> operands = ((SqlCall) from).getOperandList();
                SqlSampleSpec sampleSpec =
                        SqlLiteral.sampleValue(
                                requireNonNull(operands.get(1), () -> "operand[1] of " + from));
                if (sampleSpec instanceof SqlSampleSpec.SqlSubstitutionSampleSpec) {
                    String sampleName =
                            ((SqlSampleSpec.SqlSubstitutionSampleSpec) sampleSpec).getName();
                    datasetStack.push(sampleName);
                    convertFrom(bb, operands.get(0));
                    datasetStack.pop();
                } else if (sampleSpec instanceof SqlSampleSpec.SqlTableSampleSpec) {
                    SqlSampleSpec.SqlTableSampleSpec tableSampleSpec =
                            (SqlSampleSpec.SqlTableSampleSpec) sampleSpec;
                    convertFrom(bb, operands.get(0));

                    bb.setRoot(
                            relBuilder
                                    .push(bb.root())
                                    .sample(
                                            tableSampleSpec.isBernoulli(),
                                            tableSampleSpec.sampleRate,
                                            tableSampleSpec.isRepeatable()
                                                    ? tableSampleSpec.getRepeatableSeed()
                                                    : null)
                                    .build(),
                            true);
                } else {
                    throw new AssertionError("unknown TABLESAMPLE type: " + sampleSpec);
                }
                return;

            case TABLE_REF:
                call = (SqlCall) from;
                // ----- FLINK MODIFICATION BEGIN -----
                convertIdentifier(bb, call.operand(0), null, call.operand(1), null);
                // ----- FLINK MODIFICATION END -----
                return;

            case IDENTIFIER:
                // ----- FLINK MODIFICATION BEGIN -----
                convertIdentifier(bb, (SqlIdentifier) from, null, null, null);
                // ----- FLINK MODIFICATION END -----
                return;

            case WITH_ITEM_TABLE_REF:
                SqlWithItemTableRef withItemTableRef = (SqlWithItemTableRef) from;
                convertTransientScan(bb, withItemTableRef.getWithItem());
                return;

            case EXTEND:
                call = (SqlCall) from;
                final SqlNode operand0 = call.getOperandList().get(0);
                final SqlIdentifier id =
                        operand0.getKind() == SqlKind.TABLE_REF
                                ? ((SqlCall) operand0).operand(0)
                                : (SqlIdentifier) operand0;
                SqlNodeList extendedColumns = (SqlNodeList) call.getOperandList().get(1);
                // ----- FLINK MODIFICATION BEGIN -----
                convertIdentifier(bb, id, extendedColumns, null, null);
                // ----- FLINK MODIFICATION END -----
                return;

            case SNAPSHOT:
                convertTemporalTable(bb, (SqlCall) from);
                return;

            case JOIN:
                convertJoin(bb, (SqlJoin) from);
                return;

            case SELECT:
            case INTERSECT:
            case EXCEPT:
            case UNION:
            case FROM_QUERY:
            case PIPE_CALL:
                final RelNode rel = convertQueryRecursive(from, false, null).project();
                bb.setRoot(rel, true);
                return;

            case PIPE_INPUT:
                // If the "bb.top" flag is set, it means we are converting a pipe
                // operator call at the top of the statement; therefore, we need to
                // also convert the input with the top flag set. (This causes it to
                // retain its ordering, which would otherwise be dropped for a
                // subquery.)
                final boolean keepOrder = bb.top;
                SqlNode pipeInput = ((SqlPipeInput) from).getInput();
                while (pipeInput instanceof SqlWith) {
                    pipeInput = ((SqlWith) pipeInput).body;
                }
                final RelRoot pipeInputRoot = convertQueryRecursive(pipeInput, keepOrder, null);
                if (keepOrder) {
                    bb.setPipeInput(pipeInputRoot.rel, collation(pipeInput, pipeInputRoot, true));
                } else {
                    bb.setPipeInput(pipeInputRoot.project(), RelCollations.EMPTY);
                }
                return;

            case VALUES:
                convertValuesImpl(bb, (SqlCall) from, null);
                if (fieldNames != null) {
                    bb.setRoot(relBuilder.push(bb.root()).rename(fieldNames).build(), true);
                }
                return;

            case UNNEST:
                convertUnnest(bb, (SqlCall) from, fieldNames);
                return;

            case COLLECTION_TABLE:
                call = (SqlCall) from;

                // Dig out real call; TABLE() wrapper is just syntactic.
                assert call.getOperandList().size() == 1;
                final SqlCall call2 = call.operand(0);
                convertCollectionTable(bb, call2);
                return;

            case LATERAL:
                call = (SqlCall) from;

                // Extract and analyze lateral part of join call.
                assert call.getOperandList().size() == 1;
                final SqlCall callLateral = call.operand(0);
                convertFrom(bb, callLateral, fieldNames);
                return;

            default:
                throw new AssertionError("not a join operator " + from);
        }
    }

    private void convertUnnest(Blackboard bb, SqlCall call, @Nullable List<String> fieldNames) {
        final List<SqlNode> nodes = call.getOperandList();
        final SqlUnnestOperator operator = (SqlUnnestOperator) call.getOperator();
        for (SqlNode node : nodes) {
            replaceSubQueries(bb, node, RelOptUtil.Logic.TRUE_FALSE_UNKNOWN);
        }
        final List<RexNode> exprs = new ArrayList<>();
        Ord.forEach(
                nodes,
                (node, i) -> {
                    final RexNode e = bb.convertExpression(node);
                    final String alias = SqlValidatorUtil.alias(node, i);
                    exprs.add(relBuilder.alias(node.getParserPosition(), e, alias));
                });
        RelNode child = (null != bb.root) ? bb.root : LogicalValues.createOneRow(cluster);
        RelNode uncollect;
        try {
            if (validator().config().conformance().allowAliasUnnestItems()) {
                // Without an AS column list, mirror SqlUnnestOperator#inferReturnType
                // so Uncollect's row type stays aligned with the validator.
                List<String> itemAliases;
                if (fieldNames != null) {
                    // do not include the ordinality column name
                    itemAliases = fieldNames.subList(0, nodes.size());
                } else {
                    itemAliases = new ArrayList<>(nodes.size());
                    for (int i = 0; i < nodes.size(); i++) {
                        itemAliases.add(SqlUtil.deriveAliasFromOrdinal(i));
                    }
                }
                uncollect =
                        relBuilder
                                .push(child)
                                .project(exprs)
                                .uncollect(
                                        itemAliases,
                                        operator.withOrdinality,
                                        itemAliases.isEmpty(),
                                        false)
                                .let(r -> fieldNames == null ? r : r.rename(fieldNames))
                                .build();
            } else {
                // REVIEW danny 2020-04-26: should we unify the normal field aliases and
                // the item aliases?
                uncollect =
                        relBuilder
                                .push(child)
                                .project(exprs)
                                .uncollect(
                                        Collections.emptyList(),
                                        operator.withOrdinality,
                                        true,
                                        false)
                                .let(r -> fieldNames == null ? r : r.rename(fieldNames))
                                .build();
            }
        } catch (Exception ex) {
            SqlParserPos pos = call.getParserPosition();
            throw RESOURCE.validatorContext(
                            pos.getLineNum(),
                            pos.getColumnNum(),
                            pos.getEndLineNum(),
                            pos.getEndColumnNum())
                    .ex(ex);
        }
        bb.setRoot(uncollect, true);
    }

    protected void convertMatchRecognize(Blackboard bb, SqlMatchRecognize matchRecognize) {
        final SqlValidatorNamespace ns = getNamespace(matchRecognize);
        final SqlValidatorScope scope = validator().getMatchRecognizeScope(matchRecognize);

        final Blackboard matchBb = createBlackboard(scope, null, false);
        final RelDataType rowType = ns.getRowType();
        // convert inner query, could be a table name or a derived table
        SqlNode expr = matchRecognize.getTableRef();
        convertFrom(matchBb, expr);
        final RelNode input = matchBb.root();

        // PARTITION BY
        final SqlNodeList partitionList = matchRecognize.getPartitionList();
        final ImmutableBitSet partitionKeys = buildPartitionKeys(matchBb, partitionList);

        // ORDER BY
        // TODO combine with buildCollation method after support NULLS_FIRST/NULLS_LAST
        final SqlNodeList orderList = matchRecognize.getOrderList();
        final List<RelFieldCollation> orderKeys = new ArrayList<>();
        for (SqlNode order : orderList) {
            final RelFieldCollation.Direction direction;
            switch (order.getKind()) {
                case DESCENDING:
                    direction = RelFieldCollation.Direction.DESCENDING;
                    order = ((SqlCall) order).operand(0);
                    break;
                case NULLS_FIRST:
                case NULLS_LAST:
                    throw new AssertionError();
                default:
                    direction = RelFieldCollation.Direction.ASCENDING;
                    break;
            }
            final RelFieldCollation.NullDirection nullDirection =
                    validator().config().defaultNullCollation().last(desc(direction))
                            ? RelFieldCollation.NullDirection.LAST
                            : RelFieldCollation.NullDirection.FIRST;
            RexNode e = matchBb.convertExpression(order);
            orderKeys.add(
                    new RelFieldCollation(((RexInputRef) e).getIndex(), direction, nullDirection));
        }
        final RelCollation orders = cluster.traitSet().canonize(RelCollations.of(orderKeys));

        // convert pattern
        final Set<String> patternVarsSet = new HashSet<>();
        SqlNode pattern = matchRecognize.getPattern();
        final SqlBasicVisitor<@Nullable RexNode> patternVarVisitor =
                new PatternVarVisitor(patternVarsSet);
        final RexNode patternNode = pattern.accept(patternVarVisitor);
        if (patternNode == null) {
            throw new AssertionError("pattern is not found in " + pattern);
        }

        SqlLiteral interval = matchRecognize.getInterval();
        RexNode intervalNode = null;
        if (interval != null) {
            intervalNode = matchBb.convertLiteral(interval);
        }

        // convert subset
        final SqlNodeList subsets = matchRecognize.getSubsetList();
        final Map<String, TreeSet<String>> subsetMap = new HashMap<>();
        for (SqlNode node : subsets) {
            List<SqlNode> operands = ((SqlCall) node).getOperandList();
            SqlIdentifier left = (SqlIdentifier) operands.get(0);
            patternVarsSet.add(left.getSimple());
            final SqlNodeList rights = (SqlNodeList) operands.get(1);
            final TreeSet<String> list = new TreeSet<>(SqlIdentifier.simpleNames(rights));
            subsetMap.put(left.getSimple(), list);
        }

        SqlNode afterMatch = matchRecognize.getAfter();
        if (afterMatch == null) {
            afterMatch = SqlMatchRecognize.AfterOption.SKIP_TO_NEXT_ROW.symbol(SqlParserPos.ZERO);
        }

        final RexNode after;
        if (afterMatch instanceof SqlCall) {
            final SqlCall afterCall = (SqlCall) afterMatch;
            List<SqlNode> operands = afterCall.getOperandList();
            SqlOperator operator = afterCall.getOperator();
            assert operands.size() == 1;
            SqlIdentifier id = (SqlIdentifier) operands.get(0);
            assert patternVarsSet.contains(id.getSimple())
                    : id.getSimple() + " not defined in pattern";
            RexNode rex = rexBuilder.makeLiteral(id.getSimple());
            after =
                    rexBuilder.makeCall(
                            afterCall.getParserPosition(),
                            validator().getUnknownType(),
                            operator,
                            ImmutableList.of(rex));
        } else {
            after = matchBb.convertExpression(afterMatch);
        }

        matchBb.setPatternVarRef(true);

        // convert measures
        final ImmutableMap.Builder<String, RexNode> measureNodes = ImmutableMap.builder();
        for (SqlNode measure : matchRecognize.getMeasureList()) {
            List<SqlNode> operands = ((SqlCall) measure).getOperandList();
            String alias = ((SqlIdentifier) operands.get(1)).getSimple();
            RexNode rex = matchBb.convertExpression(operands.get(0));
            measureNodes.put(alias, rex);
        }

        // convert definitions
        final ImmutableMap.Builder<String, RexNode> definitionNodes = ImmutableMap.builder();
        for (SqlNode def : matchRecognize.getPatternDefList()) {
            replaceSubQueries(matchBb, def, RelOptUtil.Logic.UNKNOWN_AS_FALSE);
            List<SqlNode> operands = ((SqlCall) def).getOperandList();
            String alias = ((SqlIdentifier) operands.get(1)).getSimple();
            RexNode rex = matchBb.convertExpression(operands.get(0));
            definitionNodes.put(alias, rex);
        }

        final SqlLiteral rowsPerMatch = matchRecognize.getRowsPerMatch();
        final boolean allRows =
                rowsPerMatch != null
                        && rowsPerMatch.getValue() == SqlMatchRecognize.RowsPerMatchOption.ALL_ROWS;

        matchBb.setPatternVarRef(false);

        final RelFactories.MatchFactory factory = RelFactories.DEFAULT_MATCH_FACTORY;
        final RelNode rel =
                factory.createMatch(
                        input,
                        patternNode,
                        rowType,
                        matchRecognize.getStrictStart().booleanValue(),
                        matchRecognize.getStrictEnd().booleanValue(),
                        definitionNodes.build(),
                        measureNodes.build(),
                        after,
                        subsetMap,
                        allRows,
                        partitionKeys,
                        orders,
                        intervalNode);
        bb.setRoot(rel, false);
    }

    protected void convertPivot(Blackboard bb, SqlPivot pivot) {
        final SqlValidatorScope scope = validator().getJoinScope(pivot);
        final Blackboard pivotBb = createBlackboard(scope, null, false);

        // Convert input
        convertFrom(pivotBb, pivot.query);
        final RelNode input = pivotBb.root();

        final RelDataType inputRowType = input.getRowType();
        relBuilder.push(input);

        // Gather fields.
        final AggConverter aggConverter = AggConverter.create(pivotBb);
        final Set<String> usedColumnNames = pivot.usedColumnNames();

        // 1. Gather group keys.
        inputRowType.getFieldList().stream()
                .filter(field -> !usedColumnNames.contains(field.getName()))
                .forEach(
                        field ->
                                aggConverter.addGroupExpr(
                                        new SqlIdentifier(field.getName(), SqlParserPos.ZERO)));

        // 2. Gather axes.
        pivot.axisList.forEach(aggConverter::addGroupExpr);

        // 3. Gather columns used as arguments to aggregate functions.
        pivotBb.agg = aggConverter;
        final List<@Nullable String> aggAliasList = new ArrayList<>();
        assert aggConverter.aggCalls.isEmpty();
        pivot.forEachAgg(
                (alias, call) -> {
                    call.accept(aggConverter);
                    aggAliasList.add(alias);
                    assert aggConverter.aggCalls.size() == aggAliasList.size();
                });
        pivotBb.agg = null;

        // Project the fields that we will need.
        relBuilder.project(
                aggConverter.convertedInputExprs.leftList(),
                aggConverter.convertedInputExprs.rightList());

        // Build expressions.

        // 1. Build group key
        final RelBuilder.GroupKey groupKey =
                relBuilder.groupKey(
                        inputRowType.getFieldList().stream()
                                .filter(field -> !usedColumnNames.contains(field.getName()))
                                .map(
                                        field ->
                                                aggConverter.addGroupExpr(
                                                        new SqlIdentifier(
                                                                field.getName(),
                                                                SqlParserPos.ZERO)))
                                .collect(ImmutableBitSet.toImmutableBitSet()));

        // 2. Build axes, for example
        // FOR (axis1, axis2 ...) IN ...
        final List<RexNode> axes = new ArrayList<>();
        for (SqlNode axis : pivot.axisList) {
            axes.add(relBuilder.field(aggConverter.addGroupExpr(axis)));
        }

        // 3. Build aggregate expressions, for example
        // PIVOT (sum(a) AS alias1, min(b) AS alias2, ... FOR ... IN ...)
        final List<RelBuilder.AggCall> aggCalls = new ArrayList<>();
        Pair.forEach(
                aggAliasList,
                aggConverter.aggCalls,
                (alias, aggregateCall) ->
                        aggCalls.add(relBuilder.aggregateCall(aggregateCall).as(alias)));

        // 4. Build values, for example
        // IN ((v11, v12, ...) AS label1, (v21, v22, ...) AS label2, ...)
        final ImmutableList.Builder<Pair<String, List<RexNode>>> valueList =
                ImmutableList.builder();
        pivot.forEachNameValues(
                (alias, nodeList) ->
                        valueList.add(
                                Pair.of(
                                        alias,
                                        nodeList.stream()
                                                .map(bb::convertExpression)
                                                .collect(toImmutableList()))));

        final RelNode rel = relBuilder.pivot(groupKey, aggCalls, axes, valueList.build()).build();
        bb.setRoot(rel, true);
    }

    protected void convertUnpivot(Blackboard bb, SqlUnpivot unpivot) {
        final SqlValidatorScope scope = validator().getJoinScope(unpivot);
        final Blackboard unpivotBb = createBlackboard(scope, null, false);

        // Convert input
        convertFrom(unpivotBb, unpivot.query);
        final RelNode input = unpivotBb.root();
        relBuilder.push(input);

        final List<String> measureNames =
                unpivot.measureList.stream()
                        .map(node -> ((SqlIdentifier) node).getSimple())
                        .collect(toImmutableList());
        final List<String> axisNames =
                unpivot.axisList.stream()
                        .map(node -> ((SqlIdentifier) node).getSimple())
                        .collect(toImmutableList());
        final ImmutableList.Builder<Pair<List<RexLiteral>, List<RexNode>>> axisMap =
                ImmutableList.builder();
        unpivot.forEachNameValues(
                (nodeList, valueList) -> {
                    if (valueList == null) {
                        valueList =
                                new SqlNodeList(
                                        Collections.nCopies(
                                                axisNames.size(),
                                                SqlLiteral.createCharString(
                                                        SqlUnpivot.aliasValue(nodeList),
                                                        SqlParserPos.ZERO)),
                                        SqlParserPos.ZERO);
                    }
                    final List<RexLiteral> literals = new ArrayList<>();
                    Pair.forEach(
                            valueList,
                            unpivot.axisList,
                            (value, axis) -> {
                                final RelDataType type = validator().getValidatedNodeType(axis);
                                literals.add(convertLiteral((SqlLiteral) value, bb, type));
                            });
                    final List<RexNode> nodes =
                            nodeList.stream()
                                    .map(unpivotBb::convertExpression)
                                    .collect(toImmutableList());
                    axisMap.add(Pair.of(literals, nodes));
                });
        relBuilder.unpivot(unpivot.includeNulls, measureNames, axisNames, axisMap.build());
        relBuilder.convert(getNamespace(unpivot).getRowType(), false);

        bb.setRoot(relBuilder.build(), true);
    }

    private void convertTransientScan(Blackboard bb, SqlWithItem withItem) {
        final SqlValidatorNamespace fromNamespace = getNamespace(withItem).resolve();
        bb.setRoot(
                relBuilder
                        .transientScan(withItem.name.getSimple(), fromNamespace.getRowType())
                        .build(),
                true);
    }

    private void convertIdentifier(
            Blackboard bb,
            SqlIdentifier id,
            @Nullable SqlNodeList extendedColumns,
            @Nullable SqlNodeList tableHints,
            @Nullable SchemaVersion schemaVersion) {
        final SqlValidatorNamespace fromNamespace = getNamespace(id).resolve();
        if (fromNamespace.getNode() != null) {
            convertFrom(bb, fromNamespace.getNode());
            return;
        }
        final String datasetName = datasetStack.isEmpty() ? null : datasetStack.peek();
        final boolean[] usedDataset = {false};
        // ----- FLINK MODIFICATION BEGIN -----
        RelOptTable table =
                SqlValidatorUtil.getRelOptTable(
                        fromNamespace,
                        schemaVersion == null
                                ? catalogReader
                                : new FlinkCalciteCatalogSnapshotReader(
                                        catalogReader,
                                        catalogReader.getTypeFactory(),
                                        schemaVersion),
                        datasetName,
                        usedDataset);
        // ----- FLINK MODIFICATION END -----
        assert table != null : "getRelOptTable returned null for " + fromNamespace;
        if (extendedColumns != null && extendedColumns.size() > 0) {
            final SqlValidatorTable validatorTable = table.unwrapOrThrow(SqlValidatorTable.class);
            final List<RelDataTypeField> extendedFields =
                    SqlValidatorUtil.getExtendedColumns(
                            validator(), validatorTable, extendedColumns);
            table = table.extend(extendedFields);
        }
        // Review Danny 2020-01-13: hacky to construct a new table scan
        // in order to apply the hint strategies.
        final List<RelHint> hints =
                hintStrategies.apply(
                        SqlUtil.getRelHint(hintStrategies, tableHints),
                        LogicalTableScan.create(cluster, table, ImmutableList.of()));
        final RelNode tableRel = toRel(table, hints);
        bb.setRoot(tableRel, true);

        if (RelOptUtil.isPureOrder(castNonNull(bb.root)) && removeSortInSubQuery(bb.top)) {
            bb.setRoot(castNonNull(bb.root).getInput(0), true);
        }

        if (usedDataset[0]) {
            bb.setDataset(datasetName);
        }
    }

    protected void convertCollectionTable(Blackboard bb, SqlCall call) {
        final SqlOperator operator = call.getOperator();
        if (operator == SqlStdOperatorTable.TABLESAMPLE) {
            final String sampleName = SqlLiteral.unchain(call.operand(0)).getValueAs(String.class);
            datasetStack.push(sampleName);
            SqlCall cursorCall = call.operand(1);
            SqlNode query = cursorCall.operand(0);
            RelNode converted = convertQuery(query, false, false).rel;
            bb.setRoot(converted, false);
            datasetStack.pop();
            return;
        }
        replaceSubQueries(bb, call, RelOptUtil.Logic.TRUE_FALSE_UNKNOWN);

        // Expand table macro if possible. It's more efficient than
        // LogicalTableFunctionScan.
        final SqlCallBinding callBinding =
                new SqlCallBinding(bb.scope.getValidator(), bb.scope, call);
        if (operator instanceof SqlUserDefinedTableMacro) {
            final SqlUserDefinedTableMacro udf = (SqlUserDefinedTableMacro) operator;
            final TranslatableTable table = udf.getTable(callBinding);
            final RelDataType rowType = table.getRowType(typeFactory);
            CalciteSchema schema =
                    Schemas.subSchema(
                            catalogReader.getRootSchema(), udf.getNameAsId().skipLast(1).names);
            TableExpressionFactory expressionFunction =
                    clazz ->
                            Schemas.getTableExpression(
                                    requireNonNull(schema, "schema").plus(),
                                    last(udf.getNameAsId().names),
                                    table,
                                    clazz);
            RelOptTable relOptTable =
                    RelOptTableImpl.create(
                            null, rowType, udf.getNameAsId().names, table, expressionFunction);
            RelNode converted = toRel(relOptTable, ImmutableList.of());
            bb.setRoot(converted, true);
            return;
        }

        Type elementType;
        if (operator instanceof SqlUserDefinedTableFunction) {
            SqlUserDefinedTableFunction udtf = (SqlUserDefinedTableFunction) operator;
            elementType = udtf.getElementType(callBinding);
        } else {
            elementType = null;
        }

        RexNode rexCall = bb.convertExpression(call);
        final List<RelNode> inputs = bb.retrieveCursors();
        Set<RelColumnMapping> columnMappings = getColumnMappings(operator);

        LogicalTableFunctionScan callRel =
                LogicalTableFunctionScan.create(
                        cluster,
                        inputs,
                        rexCall,
                        elementType,
                        validator().getValidatedNodeType(call),
                        columnMappings);

        bb.setRoot(callRel, true);
        afterTableFunction(bb, call, callRel);
    }

    protected void afterTableFunction(
            SqlToRelConverter.Blackboard bb, SqlCall call, LogicalTableFunctionScan callRel) {}

    private void convertTemporalTable(Blackboard bb, SqlCall call) {
        final SqlSnapshot snapshot = (SqlSnapshot) call;
        final RexNode period = bb.convertExpression(snapshot.getPeriod());

        // convert inner query, could be a table name or a derived table
        SqlNode expr = snapshot.getTableRef();
        // ----- FLINK MODIFICATION BEGIN -----
        SqlNode tableRef = snapshot.getTableRef();
        // since we have reduced the period of SqlSnapshot in the validate phase, we only need to
        // check whether the period is a RexLiteral.
        // in most cases, tableRef is a SqlBasicCall and the first operand is a SqlIdentifier.
        // when using SQL Hints, tableRef will be a SqlTableRef.
        if (((tableRef instanceof SqlBasicCall
                                && ((SqlBasicCall) tableRef).operand(0) instanceof SqlIdentifier)
                        || (tableRef instanceof SqlTableRef))
                && period instanceof RexLiteral) {
            TableConfig tableConfig = ShortcutUtils.unwrapContext(relBuilder).getTableConfig();
            ZoneId zoneId = tableConfig.getLocalTimeZone();
            TimestampString timestampString =
                    ((RexLiteral) period).getValueAs(TimestampString.class);
            Preconditions.checkNotNull(
                    timestampString,
                    "The time travel expression %s can not convert to a valid timestamp string. This is a bug. Please file an issue.",
                    period);

            long timeTravelTimestamp =
                    TimestampData.fromEpochMillis(timestampString.getMillisSinceEpoch())
                            .toLocalDateTime()
                            .atZone(zoneId)
                            .toInstant()
                            .toEpochMilli();
            SqlIdentifier sqlIdentifier =
                    tableRef instanceof SqlBasicCall
                            ? ((SqlBasicCall) tableRef).operand(0)
                            : ((SqlTableRef) tableRef).operand(0);
            SchemaVersion schemaVersion = TimestampSchemaVersion.of(timeTravelTimestamp);
            convertIdentifier(bb, sqlIdentifier, null, null, schemaVersion);
        } else {
            convertFrom(bb, expr);
        }
        // ----- FLINK MODIFICATION END -----

        final RelNode snapshotRel = relBuilder.push(bb.root()).snapshot(period).build();

        bb.setRoot(snapshotRel, false);
    }

    private static @Nullable Set<RelColumnMapping> getColumnMappings(SqlOperator op) {
        SqlReturnTypeInference rti = op.getReturnTypeInference();
        if (rti == null) {
            return null;
        }
        if (rti instanceof TableFunctionReturnTypeInference) {
            TableFunctionReturnTypeInference tfrti = (TableFunctionReturnTypeInference) rti;
            return tfrti.getColumnMappings();
        } else {
            return null;
        }
    }

    /**
     * Shuttle that replace outer {@link RexInputRef} with {@link RexFieldAccess}, and adjust {@code
     * offset} to each inner {@link RexInputRef} in the lateral join condition.
     */
    private static class RexAccessShuttle extends RexShuttle {
        private final RexBuilder builder;
        private final RexCorrelVariable rexCorrel;
        private final BitSet varCols = new BitSet();

        RexAccessShuttle(RexBuilder builder, RexCorrelVariable rexCorrel) {
            this.builder = builder;
            this.rexCorrel = rexCorrel;
        }

        @Override
        public RexNode visitInputRef(RexInputRef input) {
            int i = input.getIndex() - rexCorrel.getType().getFieldCount();
            if (i < 0) {
                varCols.set(input.getIndex());
                return builder.makeFieldAccess(rexCorrel, input.getIndex());
            }
            return builder.makeInputRef(input.getType(), i);
        }
    }

    protected RelNode createJoin(
            Blackboard bb,
            RelNode leftRel,
            RelNode rightRel,
            RexNode joinCond,
            JoinRelType joinType) {
        final CorrelationUse p = getCorrelationUse(bb, rightRel);
        if (p != null) {
            RelNode innerRel = p.r;
            ImmutableBitSet requiredCols = p.requiredColumns;

            if (!joinCond.isAlwaysTrue()) {
                final RelFactories.FilterFactory factory = RelFactories.DEFAULT_FILTER_FACTORY;
                final RexCorrelVariable rexCorrel =
                        (RexCorrelVariable) rexBuilder.makeCorrel(leftRel.getRowType(), p.id);
                final RexAccessShuttle shuttle = new RexAccessShuttle(rexBuilder, rexCorrel);

                // Replace outer RexInputRef with RexFieldAccess,
                // and push lateral join predicate into inner child
                final RexNode newCond = joinCond.accept(shuttle);
                innerRel = factory.createFilter(p.r, newCond, ImmutableSet.of());
                requiredCols = ImmutableBitSet.fromBitSet(shuttle.varCols).union(p.requiredColumns);
            }

            return LogicalCorrelate.create(
                    leftRel, innerRel, ImmutableList.of(), p.id, requiredCols, joinType);
        }

        RelNode node = relBuilder.push(leftRel).push(rightRel).join(joinType, joinCond).build();

        final CorrelationUse correlationUseInJoin = getCorrelationUse(bb, node);
        if (correlationUseInJoin != null) {
            assert correlationUseInJoin.r instanceof Join;
            Join joinRelTemp = (Join) correlationUseInJoin.r;
            node =
                    LogicalJoin.create(
                            joinRelTemp.getLeft(),
                            joinRelTemp.getRight(),
                            joinRelTemp.getHints(),
                            joinRelTemp.getCondition(),
                            ImmutableSet.of(correlationUseInJoin.id),
                            joinRelTemp.getJoinType());
        }

        // If join conditions are pushed down, update the leaves.
        if (node instanceof Project) {
            final Join newJoin = (Join) node.getInputs().get(0);
            if (leaves.containsKey(leftRel)) {
                leaves.put(newJoin.getLeft(), leaves.get(leftRel));
            }
            if (leaves.containsKey(rightRel)) {
                leaves.put(newJoin.getRight(), leaves.get(rightRel));
            }
        }
        return node;
    }

    protected RelNode createAsofJoin(
            SqlParserPos pos,
            Blackboard bb,
            RelNode leftRel,
            RelNode rightRel,
            RexNode joinCond,
            RexNode matchCondition,
            JoinRelType joinType) {
        final CorrelationUse p = getCorrelationUse(bb, rightRel);
        if (p != null) {
            // Ideally this should be checked by the validator, but the correlation information
            // is not know at that point.
            throw SqlUtil.newContextException(pos, RESOURCE.asofCannotBeCorrelated());
        }

        final RelNode node =
                relBuilder
                        .push(leftRel)
                        .push(rightRel)
                        .asofJoin(joinType, joinCond, matchCondition)
                        .build();

        // If join conditions are pushed down, update the leaves.
        if (node instanceof Project) {
            final Join newJoin = (Join) node.getInputs().get(0);
            if (leaves.containsKey(leftRel)) {
                leaves.put(newJoin.getLeft(), leaves.get(leftRel));
            }
            if (leaves.containsKey(rightRel)) {
                leaves.put(newJoin.getRight(), leaves.get(rightRel));
            }
        }
        return node;
    }

    /**
     * Returns the number of fields before a namespace in the FROM list of a scope, or -1 if the
     * namespace is not in the list.
     */
    private static int fieldOffset(SqlValidatorScope scope, SqlValidatorNamespace namespace) {
        int offset = 0;
        if (scope instanceof ListScope) {
            for (SqlValidatorNamespace child : ((ListScope) scope).getChildren()) {
                if (child == namespace) {
                    return offset;
                }
                offset += child.getRowType().getFieldCount();
            }
        }
        return -1;
    }

    private @Nullable CorrelationUse getCorrelationUse(Blackboard bb, final RelNode r0) {
        final Set<CorrelationId> correlatedVariables = RelOptUtil.getVariablesUsed(r0);
        if (correlatedVariables.isEmpty()) {
            return null;
        }
        final ImmutableBitSet.Builder requiredColumns = ImmutableBitSet.builder();
        final List<CorrelationId> correlNames = new ArrayList<>();
        // Mapping from (correlId, originalFieldIndex) to the new field index: the
        // projected index for aggregation, or the index relative to the join inputs
        final Map<Pair<CorrelationId, Integer>, Integer> fieldMapping = new HashMap<>();
        // Offset in the FROM list of the first input of the join that defines the
        // variable, and the row type of the variable, which spans the FROM list
        int offset = 0;
        RelDataType correlRowType = null;

        for (CorrelationId correlName : correlatedVariables) {
            DeferredLookup lookup =
                    requireNonNull(
                            mapCorrelToDeferred.get(correlName),
                            () -> "correlation variable is not found: " + correlName);
            RexFieldAccess fieldAccess = lookup.getFieldAccess(correlName);
            String originalFieldName = fieldAccess.getField().getName();

            final SqlNameMatcher nameMatcher = bb.getValidator().getCatalogReader().nameMatcher();
            final SqlValidatorScope.ResolvedImpl resolved = new SqlValidatorScope.ResolvedImpl();
            lookup.bb.scope.resolve(
                    ImmutableList.of(lookup.originalRelName), nameMatcher, false, resolved);
            assert resolved.count() == 1;
            final SqlValidatorScope.Resolve resolve = resolved.only();
            final RelDataType rowType = resolve.rowType();
            final int childNamespaceIndex = resolve.path.steps().get(0).i;
            final SqlValidatorScope ancestorScope = resolve.scope;
            boolean correlInCurrentScope = bb.scope.isWithin(ancestorScope);

            if (!correlInCurrentScope) {
                continue;
            }

            if (bb.scope instanceof JoinScope) {
                // The variable belongs to the join whose inputs contain the item it
                // references. These inputs need not start the FROM list, as
                // "b CROSS JOIN LATERAL (... b.x ...)" in "FROM a, b CROSS JOIN ...".
                final List<SqlValidatorNamespace> joinChildren =
                        ((JoinScope) bb.scope).getChildren();
                if (joinChildren.stream().noneMatch(ns -> ns == resolve.namespace)) {
                    continue;
                }
                offset = fieldOffset(ancestorScope, joinChildren.get(0));
                Litmus.THROW.check(offset >= 0, "join input is not in the FROM list");
            }

            int namespaceOffset = 0;
            if (childNamespaceIndex > 0) {
                // If not the first child, need to figure out the width
                // of output types from all the preceding namespaces
                assert ancestorScope instanceof ListScope;
                List<SqlValidatorNamespace> children = ((ListScope) ancestorScope).getChildren();

                for (int i = 0; i < childNamespaceIndex; i++) {
                    SqlValidatorNamespace child = children.get(i);
                    namespaceOffset += child.getRowType().getFieldCount();
                }
            }

            RexFieldAccess topLevelFieldAccess = fieldAccess;
            while (topLevelFieldAccess.getReferenceExpr() instanceof RexFieldAccess) {
                topLevelFieldAccess = (RexFieldAccess) topLevelFieldAccess.getReferenceExpr();
            }
            final int originalFieldIndex = topLevelFieldAccess.getField().getIndex();
            final RelDataTypeField field =
                    rowType.getFieldList().get(originalFieldIndex - namespaceOffset);
            int pos = namespaceOffset + field.getIndex();

            assert field.getType() == topLevelFieldAccess.getField().getType();

            assert pos != -1;

            // bb.root is an aggregate and only projects group by
            // keys.
            Map<Integer, Integer> exprProjection = bb.mapRootRelToFieldProjection.get(bb.root);
            if (exprProjection != null) {
                // sub-query can reference group by keys projected from
                // the root of the outer relation.
                Integer projection = exprProjection.get(pos);
                if (projection != null) {
                    fieldMapping.put(Pair.of(correlName, originalFieldIndex), projection);
                    pos = projection;
                } else {
                    // correl not grouped
                    throw new AssertionError(
                            "Identifier '"
                                    + lookup.originalRelName
                                    + "."
                                    + originalFieldName
                                    + "' is not a group expr");
                }
            } // end for correlName

            requiredColumns.set(pos - offset);
            correlNames.add(correlName);
            // Each reference to the FROM list has its own variable, and all of them
            // have the row type of the FROM list; they are merged below
            final RelDataType type = topLevelFieldAccess.getReferenceExpr().getType();
            Litmus.THROW.check(
                    correlRowType == null || correlRowType.equals(type),
                    "variables of one FROM list have different row types: {} and {}",
                    correlRowType,
                    type);
            correlRowType = type;
        }

        if (correlNames.isEmpty()) {
            // None of the correlating variables originated in this scope.
            return null;
        }

        RelNode r = r0;
        if (correlNames.size() > 1) {
            // The same table was referenced more than once.
            // So we deduplicate.
            r =
                    DeduplicateCorrelateVariables.go(
                            rexBuilder, correlNames.get(0), Util.skip(correlNames), r0);
            // Add new node to leaves.
            leaves.put(r, r.getRowType().getFieldCount());
        }

        // A join scope never has an aggregate root
        Litmus.THROW.check(fieldMapping.isEmpty() || offset == 0, "aggregate root in a join scope");
        RelDataType newCorrelRowType = null;
        if (!fieldMapping.isEmpty()) {
            newCorrelRowType = bb.root().getRowType();
        } else if (offset > 0) {
            final List<RelDataTypeField> fields =
                    requireNonNull(correlRowType, "correlRowType").getFieldList();
            for (int i = offset; i < fields.size(); i++) {
                fieldMapping.put(Pair.of(correlNames.get(0), i), i - offset);
            }
            newCorrelRowType = typeFactory.createStructType(fields.subList(offset, fields.size()));
        } else if (readsPipeInput(bb.scope)) {
            // The rel of a pipe operator's input may have trailing columns for
            // sort keys (see convertFrom), which the correlation variable lacks.
            // Change the type of the variable to the rel's row type.
            newCorrelRowType = bb.root().getRowType();
            for (int i = 0; i < newCorrelRowType.getFieldCount(); i++) {
                fieldMapping.put(Pair.of(correlNames.get(0), i), i);
            }
        }
        if (newCorrelRowType != null) {
            // Rewrite the RelNode tree to update the row type and field indices of
            // the correlation variable
            r =
                    r.accept(
                            new CorrelationFieldMappingShuttle(
                                    rexBuilder,
                                    correlNames.get(0),
                                    newCorrelRowType,
                                    fieldMapping));
        }

        return new CorrelationUse(correlNames.get(0), requiredColumns.build(), r);
    }

    /**
     * Determines whether a sub-query is non-correlated. Note that a non-correlated sub-query can
     * contain correlated references, provided those references do not reference select statements
     * that are parents of the sub-query.
     *
     * @param subq the sub-query
     * @param bb blackboard used while converting the sub-query, i.e., the blackboard of the parent
     *     query of this sub-query
     * @return true if the sub-query is non-correlated
     */
    private boolean isSubQueryNonCorrelated(RelNode subq, Blackboard bb) {
        Set<CorrelationId> correlatedVariables = RelOptUtil.getVariablesUsed(subq);
        for (CorrelationId correlName : correlatedVariables) {
            DeferredLookup lookup =
                    requireNonNull(
                            mapCorrelToDeferred.get(correlName),
                            () -> "correlation variable is not found: " + correlName);
            String originalRelName = lookup.originalRelName;

            final SqlNameMatcher nameMatcher =
                    lookup.bb.scope.getValidator().getCatalogReader().nameMatcher();
            final SqlValidatorScope.ResolvedImpl resolved = new SqlValidatorScope.ResolvedImpl();
            lookup.bb.scope.resolve(
                    ImmutableList.of(originalRelName), nameMatcher, false, resolved);

            SqlValidatorScope ancestorScope = resolved.only().scope;

            // If the correlated reference is in a scope that's "above" the
            // sub-query, then this is a correlated sub-query.
            SqlValidatorScope parentScope = bb.scope;
            do {
                if (ancestorScope == parentScope) {
                    return false;
                }
                if (parentScope instanceof DelegatingScope) {
                    parentScope = ((DelegatingScope) parentScope).getParent();
                } else {
                    break;
                }
            } while (parentScope != null);
        }
        return true;
    }

    /**
     * Returns a list of fields to be prefixed to each relational expression.
     *
     * @return List of system fields
     */
    protected List<RelDataTypeField> getSystemFields() {
        return Collections.emptyList();
    }

    private void convertJoin(Blackboard bb, SqlJoin join) {
        SqlValidator validator = validator();
        final SqlValidatorScope scope = validator.getJoinScope(join);
        final Blackboard fromBlackboard = createBlackboard(scope, null, false);

        SqlNode left = join.getLeft();
        SqlNode right = join.getRight();
        JoinType joinType = join.getJoinType();
        final SqlValidatorScope leftScope = validator.getJoinScope(left);
        final Blackboard leftBlackboard = createBlackboard(leftScope, null, false);
        final SqlValidatorScope rightScope = validator.getJoinScope(right);
        final Blackboard rightBlackboard = createBlackboard(rightScope, null, false);
        convertFrom(leftBlackboard, left);
        final RelNode leftRel = requireNonNull(leftBlackboard.root, "leftBlackboard.root");
        convertFrom(rightBlackboard, right);
        final RelNode tempRightRel = requireNonNull(rightBlackboard.root, "rightBlackboard.root");

        final JoinConditionType conditionType = join.getConditionType();
        RexNode condition;
        RelNode rightRel;
        if (join.isNatural()) {
            condition = convertNaturalCondition(getNamespace(left), getNamespace(right));
            rightRel = tempRightRel;
        } else {
            switch (conditionType) {
                case NONE:
                    condition = rexBuilder.makeLiteral(true);
                    rightRel = tempRightRel;
                    break;
                case USING:
                    condition =
                            convertUsingCondition(join, getNamespace(left), getNamespace(right));
                    rightRel = tempRightRel;
                    break;
                case ON:
                    SqlNode sqlCondition =
                            requireNonNull(
                                    join.getCondition(), () -> "getCondition for join " + join);
                    findSubQueries(
                            fromBlackboard, sqlCondition, RelOptUtil.Logic.UNKNOWN_AS_FALSE, false);
                    if (config.isExpand()
                            && joinType == JoinType.INNER
                            && !fromBlackboard.subQueryList.isEmpty()) {
                        setRootToJoin(
                                bb,
                                convertInnerJoinWithSubQueries(
                                        fromBlackboard, sqlCondition, leftRel, tempRightRel));
                        return;
                    }
                    Pair<RexNode, RelNode> conditionAndRightNode =
                            convertOnCondition(fromBlackboard, sqlCondition, leftRel, tempRightRel);
                    condition = conditionAndRightNode.left;
                    rightRel = conditionAndRightNode.right;
                    break;
                default:
                    throw Util.unexpected(conditionType);
            }
        }
        condition = simplifyPredicate(condition);

        final RelNode joinRel;
        if (joinType == JoinType.ASOF || joinType == JoinType.LEFT_ASOF) {
            SqlNode sqlMatchCondition =
                    requireNonNull(
                            ((SqlAsofJoin) join).getMatchCondition(),
                            () -> "getCondition for join " + join);
            Pair<RexNode, RelNode> conditionAndRightNode =
                    convertOnCondition(fromBlackboard, sqlMatchCondition, leftRel, tempRightRel);
            RexNode matchCondition = conditionAndRightNode.left;
            matchCondition = simplifyPredicate(matchCondition);
            rightRel = conditionAndRightNode.right;
            joinRel =
                    createAsofJoin(
                            join.getParserPosition(),
                            fromBlackboard,
                            leftRel,
                            rightRel,
                            condition,
                            matchCondition,
                            convertJoinType(joinType));
        } else {
            joinRel =
                    createJoin(
                            fromBlackboard,
                            leftRel,
                            rightRel,
                            condition,
                            convertJoinType(joinType));
        }
        setRootToJoin(bb, joinRel);
    }

    /** Sets a converted join as the root of a blackboard. */
    private void setRootToJoin(Blackboard bb, RelNode joinRel) {
        relBuilder.push(joinRel);
        relBuilder.project(relBuilder.fields());
        bb.setRoot(relBuilder.build(), false);
    }

    /**
     * Converts an inner join whose ON condition has sub-queries, when sub-queries are expanded.
     *
     * <p>{@code L JOIN R ON c} is equivalent to {@code (L CROSS JOIN R) WHERE c}, so the
     * sub-queries are expanded as in a WHERE clause. For example,
     *
     * <blockquote>
     *
     * <pre>
     * SELECT e.ename, d.name
     * FROM emp AS e JOIN dept AS d
     * ON e.deptno = d.deptno AND e.sal = (SELECT MAX(s.sal) FROM emp AS s)
     * </pre>
     *
     * </blockquote>
     *
     * <p>becomes
     *
     * <blockquote>
     *
     * <pre>
     * LogicalProject(ENAME=[$1], NAME=[$10])                    -- drops $11; merged into SELECT
     *   LogicalFilter(condition=[AND(=($7, $9), =($5, $11))])   -- the ON condition
     *     LogicalJoin(condition=[true], joinType=[left])        -- joins the sub-query
     *       LogicalJoin(condition=[true], joinType=[inner])     -- cross join of EMP and DEPT
     *         LogicalTableScan(table=[[CATALOG, SALES, EMP]])
     *         LogicalTableScan(table=[[CATALOG, SALES, DEPT]])
     *       LogicalAggregate(group=[{}], EXPR$0=[MAX($0)])      -- the sub-query; MAX is $11
     *         LogicalProject(SAL=[$5])
     *           LogicalTableScan(table=[[CATALOG, SALES, EMP]])
     * </pre>
     *
     * </blockquote>
     */
    private RelNode convertInnerJoinWithSubQueries(
            Blackboard bb, SqlNode condition, RelNode leftRel, RelNode rightRel) {
        final RelNode crossJoin =
                createJoin(bb, leftRel, rightRel, rexBuilder.makeLiteral(true), JoinRelType.INNER);
        bb.setRoot(crossJoin, false);
        replaceSubQueries(bb, condition, RelOptUtil.Logic.UNKNOWN_AS_FALSE);
        final RexNode conditionExp = simplifyPredicate(bb.convertExpression(condition));
        if (bb.root() == crossJoin) {
            // No sub-query was joined, for example in "x IN (1, 2)"
            return createJoin(bb, leftRel, rightRel, conditionExp, JoinRelType.INNER);
        }
        final RelNode filter =
                conditionExp.isAlwaysTrue()
                        ? bb.root()
                        : createFilterWithVariables(bb, conditionExp);
        final int fieldCount = crossJoin.getRowType().getFieldCount();
        return relBuilder
                .push(filter)
                .project(relBuilder.fields(ImmutableBitSet.range(fieldCount)))
                .build();
    }

    private RexNode convertNaturalCondition(
            SqlValidatorNamespace leftNamespace, SqlValidatorNamespace rightNamespace) {
        final List<String> columnList =
                SqlValidatorUtil.deriveNaturalJoinColumnList(
                        catalogReader.nameMatcher(),
                        leftNamespace.getRowType(),
                        rightNamespace.getRowType());
        return convertUsing(leftNamespace, rightNamespace, columnList);
    }

    private RexNode convertUsingCondition(
            SqlJoin join,
            SqlValidatorNamespace leftNamespace,
            SqlValidatorNamespace rightNamespace) {
        final SqlNodeList list =
                requireNonNull(
                        (SqlNodeList) join.getCondition(), () -> "getCondition for join " + join);
        return convertUsing(
                leftNamespace,
                rightNamespace,
                ImmutableList.copyOf(SqlIdentifier.simpleNames(list)));
    }

    /**
     * This currently does not expand correlated full outer joins correctly. Replaying on the right
     * side to correctly support left joins multiplicities.
     *
     * <blockquote>
     *
     * <pre>
     *   SELECT *
     *   FROM t1
     *   LEFT JOIN t2 ON
     *    EXIST(SELECT t3.c3 WHERE t1.c1 = t3.c1 AND t2.c2 = t3.c2)
     *    AND NOT (t2.t2 = 2)
     * </pre>
     *
     * </blockquote>
     *
     * <p>Given the de-correlated query produces:
     *
     * <blockquote>
     *
     * <pre>
     *  t1.c1 | t2.c2
     *  ------+------
     *    1   |  1
     *    1   |  2
     * </pre>
     *
     * </blockquote>
     *
     * <p>If correlated query was replayed on the left side, then an extra rows would be emitted for
     * every {code t1.c1 = 1}, where it failed to join to right side due to {code NOT(t2.t2 = 2)}.
     * However, if the query is joined on the right, side multiplicity is maintained.
     */
    private Pair<RexNode, RelNode> convertOnCondition(
            Blackboard bb, SqlNode condition, RelNode leftRel, RelNode rightRel) {
        bb.setRoot(ImmutableList.of(leftRel, rightRel), leftRel, leftRel instanceof LogicalJoin);
        replaceSubQueries(bb, condition, RelOptUtil.Logic.UNKNOWN_AS_FALSE);
        final RelNode newRightRel =
                bb.root == null || bb.registered.isEmpty() ? rightRel : bb.reRegister(rightRel);
        bb.setRoot(ImmutableList.of(leftRel, newRightRel));
        RexNode conditionExp = bb.convertExpression(condition);
        if (conditionExp instanceof RexInputRef && newRightRel != rightRel) {
            int leftFieldCount = leftRel.getRowType().getFieldCount();
            List<RelDataTypeField> rightFieldList = newRightRel.getRowType().getFieldList();
            int rightFieldCount = newRightRel.getRowType().getFieldCount();
            conditionExp =
                    rexBuilder.makeInputRef(
                            rightFieldList.get(rightFieldCount - 1).getType(),
                            leftFieldCount + rightFieldCount - 1);
        }
        return Pair.of(conditionExp, newRightRel);
    }

    /**
     * Returns an expression for matching columns of a USING clause or inferred from NATURAL JOIN.
     * "a JOIN b USING (x, y)" becomes "a.x = b.x AND a.y = b.y". Returns null if the column list is
     * empty.
     *
     * @param leftNamespace Namespace of left input to join
     * @param rightNamespace Namespace of right input to join
     * @param nameList List of column names to join on
     * @return Expression to match columns from name list, or true if name list is empty
     */
    private RexNode convertUsing(
            SqlValidatorNamespace leftNamespace,
            SqlValidatorNamespace rightNamespace,
            List<String> nameList) {
        final SqlNameMatcher nameMatcher = catalogReader.nameMatcher();
        final List<RexNode> list = new ArrayList<>();
        for (String name : nameList) {
            // For each field joined on we compare the types from the left and right relation
            List<RexNode> operands = new ArrayList<>(2);
            List<RelDataType> comparedTypes = new ArrayList<>(2);
            int offset = 0;
            for (SqlValidatorNamespace n : ImmutableList.of(leftNamespace, rightNamespace)) {
                final RelDataType rowType = n.getRowType();
                final RelDataTypeField field = nameMatcher.field(rowType, name);
                if (field == null) {
                    throw new AssertionError(
                            "field "
                                    + name
                                    + " is not found in "
                                    + rowType
                                    + " with "
                                    + nameMatcher);
                }

                comparedTypes.add(field.getType());
                operands.add(rexBuilder.makeInputRef(field.getType(), offset + field.getIndex()));
                offset += rowType.getFieldList().size();
            }

            // FLINK MODIFICATION BEGIN
            RelDataType resultType =
                    validator().config().typeCoercionEnabled()
                            ? validator()
                                    .getTypeCoercion()
                                    .commonTypeForBinaryComparison(
                                            comparedTypes.get(0), comparedTypes.get(1))
                            : null;
            if (resultType == null) {
                // Leave call unchanged (as it happens in TypeCoercionImpl#binaryComparisonCoercion)
                list.add(rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, operands));
            } else {
                List<RexNode> castedOperands = new ArrayList<>();
                for (int i = 0; i < operands.size(); i++) {
                    RexNode operand = operands.get(i);
                    RelDataType fieldType = comparedTypes.get(i);
                    RexNode expr = operand;
                    if (!fieldType.equals(resultType)) {
                        expr = rexBuilder.makeCast(resultType, operand, true, false);
                    }
                    castedOperands.add(expr);
                }
                list.add(rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, castedOperands));
            }
        }
        // FLINK MODIFICATION END
        return RexUtil.composeConjunction(rexBuilder, list);
    }

    private static JoinRelType convertJoinType(JoinType joinType) {
        switch (joinType) {
            case COMMA:
            case INNER:
            case CROSS:
                return JoinRelType.INNER;
            case FULL:
                return JoinRelType.FULL;
            case LEFT:
                return JoinRelType.LEFT;
            case RIGHT:
                return JoinRelType.RIGHT;
            case ASOF:
                return JoinRelType.ASOF;
            case LEFT_ASOF:
                return JoinRelType.LEFT_ASOF;
            default:
                throw Util.unexpected(joinType);
        }
    }

    /**
     * Converts the SELECT, GROUP BY and HAVING clauses of an aggregate query.
     *
     * <p>This method extracts SELECT, GROUP BY and HAVING clauses, and creates an {@link
     * AggConverter}, then delegates to {@link #createAggImpl}. Derived class may override this
     * method to change any of those clauses or specify a different {@link AggConverter}.
     *
     * @param bb Scope within which to resolve identifiers
     * @param select Query
     * @param orderExprList Additional expressions needed to implement ORDER BY
     * @param extraList Additional expressions needed to implement QUALIFY
     */
    protected void convertAgg(
            Blackboard bb, SqlSelect select, List<SqlNode> orderExprList, List<SqlNode> extraList) {
        requireNonNull(bb.root, "bb.root");
        List<SqlNode> groupList = first(select.getGroup(), ImmutableList.of());
        List<SqlNode> selectList = select.getSelectList();
        SqlNode having = select.getHaving();

        final AggConverter aggConverter =
                AggConverter.create(
                        bb,
                        (AggregatingSelectScope) validator().getSelectScope(select),
                        validator());
        createAggImpl(bb, aggConverter, selectList, groupList, having, orderExprList, extraList);
    }

    private void createAggImpl(
            Blackboard bb,
            final AggConverter aggConverter,
            List<SqlNode> selectList,
            List<SqlNode> groupList,
            @Nullable SqlNode having,
            List<SqlNode> orderExprList,
            List<SqlNode> extraList) {
        // Find aggregate functions in SELECT and HAVING clause
        final AggregateFinder aggregateFinder = new AggregateFinder();
        aggregateFinder.visitAll(selectList);
        if (having != null) {
            having.accept(aggregateFinder);
        }

        // first replace the sub-queries inside the aggregates
        // because they will provide input rows to the aggregates.
        aggregateFinder.list.forEach(
                e -> replaceSubQueries(bb, e, RelOptUtil.Logic.TRUE_FALSE_UNKNOWN));

        // also replace sub-queries inside filters in the aggregates
        aggregateFinder.filterList.forEach(
                e -> replaceSubQueries(bb, e, RelOptUtil.Logic.TRUE_FALSE_UNKNOWN));

        // also replace sub-queries inside ordering spec in the aggregates
        aggregateFinder.orderList.forEach(
                e -> replaceSubQueries(bb, e, RelOptUtil.Logic.TRUE_FALSE_UNKNOWN));

        // also replace sub-queries inside GROUP BY
        groupList.forEach(e -> replaceSubQueries(bb, e, RelOptUtil.Logic.TRUE_FALSE_UNKNOWN));

        // register the group exprs

        // build a map to remember the projections from the top scope to the
        // output of the current root.
        //
        // Calcite allows expressions, not just column references in
        // group by list. This is not SQL 2003 compliant, but hey.

        final AggregatingSelectScope.Resolved r = aggConverter.getResolved();
        for (SqlNode e : r.groupExprList) {
            aggConverter.addGroupExpr(e);
        }

        final RexNode havingExpr;
        final PairList<RexNode, String> projects = PairList.of();

        try {
            checkArgument(bb.agg == null, "already in agg mode");
            bb.agg = aggConverter;

            // convert the select and having expressions, so that the
            // agg converter knows which aggregations are required

            for (SqlNode expr : selectList) {
                expr.accept(aggConverter);
                // Assert we don't have dangling items left in the stack
                assert !aggConverter.inOver;
            }
            for (SqlNode expr : orderExprList) {
                expr.accept(aggConverter);
                assert !aggConverter.inOver;
            }
            if (having != null) {
                having.accept(aggConverter);
                assert !aggConverter.inOver;
            }
            for (SqlNode expr : extraList) {
                expr.accept(aggConverter);
                assert !aggConverter.inOver;
            }

            // compute inputs to the aggregator
            final PairList<RexNode, @Nullable String> preExprs;
            if (aggConverter.convertedInputExprs.isEmpty()) {
                // Special case for COUNT(*), where we can end up with no inputs
                // at all.  The rest of the system doesn't like 0-tuples, so we
                // select a dummy constant here.
                final RexNode zero = rexBuilder.makeExactLiteral(BigDecimal.ZERO);
                preExprs = PairList.of(zero, null);
            } else {
                preExprs = aggConverter.convertedInputExprs;
            }

            final RelNode inputRel = bb.root();

            // Project the expressions required by agg and having.
            // Using LogicalProject.create to avoid bloat optimizations in RelBuilder.
            RelNode intermediateProject =
                    LogicalProject.create(
                            inputRel,
                            ImmutableList.of(),
                            preExprs.leftList(),
                            preExprs.rightList(),
                            ImmutableSet.of());
            final RelNode r2;
            // deal with correlation
            final CorrelationUse p = getCorrelationUse(bb, intermediateProject);
            if (p != null) {
                assert p.r instanceof Project;
                // correlation variables have been normalized in p.r, we should use expressions
                // in p.r instead of the original exprs
                Project project1 = (Project) p.r;
                r2 =
                        relBuilder
                                .push(bb.root())
                                .projectNamed(
                                        project1.getProjects(),
                                        project1.getRowType().getFieldNames(),
                                        true,
                                        ImmutableSet.of(p.id))
                                .build();
            } else {
                r2 =
                        relBuilder
                                .push(inputRel)
                                .projectNamed(preExprs.leftList(), preExprs.rightList(), false)
                                .build();
            }
            bb.setRoot(r2, false);
            bb.mapRootRelToFieldProjection.put(bb.root(), r.groupExprProjection);

            // REVIEW jvs 31-Oct-2007:  doesn't the declaration of
            // monotonicity here assume sort-based aggregation at
            // the physical level?

            // Tell bb which of group columns are sorted.
            bb.columnMonotonicities.clear();
            groupList.forEach(e -> bb.columnMonotonicities.add(bb.scope.getMonotonicity(e)));

            // Add the aggregator
            bb.setRoot(
                    createAggregate(bb, r.groupSet, r.groupSets.asList(), aggConverter.aggCalls),
                    false);
            bb.mapRootRelToFieldProjection.put(bb.root(), r.groupExprProjection);

            // Replace sub-queries in having here and modify having to use
            // the replaced expressions
            if (having != null) {
                SqlNode newHaving = pushDownNotForIn(bb.scope, having);
                replaceSubQueries(bb, newHaving, RelOptUtil.Logic.UNKNOWN_AS_FALSE);
                RexNode having0 = bb.convertExpression(newHaving);
                havingExpr = simplifyPredicate(having0);
            } else {
                havingExpr = relBuilder.literal(true);
            }

            // Now convert the other sub-queries in the select list.
            // This needs to be done separately from the sub-query inside
            // any aggregate in the select list, and after the aggregate rel
            // is allocated.
            selectList.forEach(e -> replaceSubQueries(bb, e, RelOptUtil.Logic.TRUE_FALSE_UNKNOWN));

            // Now sub-queries in the entire select list have been converted.
            // Convert the select expressions to get the final list to be
            // projected.
            int k = 0;

            // For select expressions, use the field names previously assigned
            // by the validator. If we derive afresh, we might generate names
            // like "EXPR$2" that don't match the names generated by the
            // validator. This is especially the case when there are system
            // fields; system fields appear in the relnode's rowtype but do not
            // (yet) appear in the validator type.
            final SelectScope selectScope =
                    requireNonNull(SqlValidatorUtil.getEnclosingSelectScope(bb.scope));
            final SqlValidatorNamespace selectNamespace = getNamespace(selectScope.getNode());
            final List<String> names = selectNamespace.getRowType().getFieldNames();
            int sysFieldCount = selectList.size() - names.size();
            for (SqlNode expr : selectList) {
                projects.add(
                        bb.convertExpression(expr),
                        k < sysFieldCount
                                ? SqlValidatorUtil.alias(expr, k++)
                                : names.get(k++ - sysFieldCount));
            }

            for (SqlNode expr : orderExprList) {
                projects.add(bb.convertExpression(expr), SqlValidatorUtil.alias(expr, k++));
            }
            for (SqlNode expr : extraList) {
                projects.add(bb.convertExpression(expr), SqlValidatorUtil.alias(expr, k++));
            }
        } finally {
            bb.agg = null;
        }

        // implement HAVING (we have already checked that it is non-trivial)
        relBuilder.push(bb.root());
        // Set the correlation variables used in this sub-query to the filter node,
        // same logic is being used for the filter generated in where clause.
        Set<CorrelationId> variableSet = new HashSet<>();
        RexSubQuery subQ = RexUtil.SubQueryFinder.find(havingExpr);
        if (subQ != null) {
            CorrelationUse p = getCorrelationUse(bb, subQ.rel);
            if (p != null) {
                variableSet.add(p.id);
            }
        }
        relBuilder.filter(variableSet, havingExpr);

        // implement the SELECT list
        relBuilder.project(projects.leftList(), projects.rightList()).rename(projects.rightList());

        RelNode tmpProject = relBuilder.build();

        // Check for correlation variables that may be used in the SELECT list
        final RelNode finalProject;
        final CorrelationUse correlationUse = getCorrelationUse(bb, tmpProject);
        if (correlationUse != null) {
            assert correlationUse.r instanceof Project;
            // correlation variables have been normalized in correlationUse.r,
            // we should use expressions in correlationUse.r
            Project project1 = (Project) correlationUse.r;
            finalProject =
                    relBuilder
                            .push(tmpProject.getInput(0))
                            .project(
                                    project1.getProjects(),
                                    project1.getRowType().getFieldNames(),
                                    true,
                                    ImmutableSet.of(correlationUse.id))
                            .build();
        } else {
            finalProject = tmpProject;
        }

        bb.setRoot(finalProject, false);

        // Tell bb which of group columns are sorted.
        bb.columnMonotonicities.clear();
        selectList.forEach(e -> bb.columnMonotonicities.add(bb.scope.getMonotonicity(e)));
    }

    /**
     * Creates an Aggregate.
     *
     * <p>In case the aggregate rel changes the order in which it projects fields, the <code>
     * groupExprProjection</code> parameter is provided, and the implementation of this method may
     * modify it.
     *
     * <p>The <code>sortedCount</code> parameter is the number of expressions known to be monotonic.
     * These expressions must be on the leading edge of the grouping keys. The default
     * implementation of this method ignores this parameter.
     *
     * @param bb Blackboard
     * @param groupSet Bit set of ordinals of grouping columns
     * @param groupSets Grouping sets
     * @param aggCalls Array of calls to aggregate functions
     * @return LogicalAggregate
     */
    protected RelNode createAggregate(
            Blackboard bb,
            ImmutableBitSet groupSet,
            ImmutableList<ImmutableBitSet> groupSets,
            List<AggregateCall> aggCalls) {
        relBuilder.push(bb.root());
        final RelBuilder.GroupKey groupKey = relBuilder.groupKey(groupSet, groupSets);
        return relBuilder.aggregate(groupKey, aggCalls).build();
    }

    public RexDynamicParam convertDynamicParam(final SqlDynamicParam dynamicParam) {
        // REVIEW jvs 8-Jan-2005:  dynamic params may be encountered out of
        // order.  Should probably cross-check with the count from the parser
        // at the end and make sure they all got filled in.  Why doesn't List
        // have a resize() method?!?  Make this a utility.
        while (dynamicParam.getIndex() >= dynamicParamSqlNodes.size()) {
            dynamicParamSqlNodes.add(null);
        }

        dynamicParamSqlNodes.set(dynamicParam.getIndex(), dynamicParam);
        return rexBuilder.makeDynamicParam(
                getDynamicParamType(dynamicParam.getIndex()), dynamicParam.getIndex());
    }

    /**
     * Creates a list of collations required to implement the ORDER BY clause, if there is one.
     * Populates <code>extraOrderExprs</code> with any sort expressions which are not in the select
     * clause.
     *
     * @param bb Scope within which to resolve identifiers
     * @param select Select clause. Never null, because we invent a dummy SELECT if ORDER BY is
     *     applied to a set operation (UNION etc.)
     * @param orderList Order by clause, may be null
     * @param extraOrderExprs Sort expressions which are not in the select clause (output)
     * @param collationList List of collations (output)
     */
    protected void gatherOrderExprs(
            Blackboard bb,
            SqlSelect select,
            @Nullable SqlNodeList orderList,
            List<SqlNode> extraOrderExprs,
            List<RelFieldCollation> collationList) {
        // TODO:  add validation rules to SqlValidator also
        requireNonNull(bb.root);
        requireNonNull(select, "select");
        if (orderList == null) {
            return;
        }

        // DISTINCT ON needs the ORDER BY even if the sort is removed
        if (removeSortInSubQuery(bb.top) && !select.isDistinctOn()) {
            SqlNode offset = select.getOffset();
            if ((offset == null
                            || (offset instanceof SqlLiteral
                                    && Objects.equals(
                                            ((SqlLiteral) offset).bigDecimalValue(),
                                            BigDecimal.ZERO)))
                    && select.getFetch() == null) {
                return;
            }
        }

        for (SqlNode orderItem : orderList) {
            collationList.add(
                    convertOrderItem(
                            select,
                            orderItem,
                            extraOrderExprs,
                            RelFieldCollation.Direction.ASCENDING,
                            RelFieldCollation.NullDirection.UNSPECIFIED));
        }
    }

    protected RelFieldCollation convertOrderItem(
            SqlSelect select,
            SqlNode orderItem,
            List<SqlNode> extraExprs,
            RelFieldCollation.Direction direction,
            RelFieldCollation.NullDirection nullDirection) {
        // Handle DESC keyword, e.g. 'select a, b from t order by a desc'.
        switch (orderItem.getKind()) {
            case DESCENDING:
                return convertOrderItem(
                        select,
                        ((SqlCall) orderItem).operand(0),
                        extraExprs,
                        RelFieldCollation.Direction.DESCENDING,
                        nullDirection);
            case NULLS_FIRST:
                return convertOrderItem(
                        select,
                        ((SqlCall) orderItem).operand(0),
                        extraExprs,
                        direction,
                        RelFieldCollation.NullDirection.FIRST);
            case NULLS_LAST:
                return convertOrderItem(
                        select,
                        ((SqlCall) orderItem).operand(0),
                        extraExprs,
                        direction,
                        RelFieldCollation.NullDirection.LAST);
            default:
                break;
        }

        final SqlValidator validator = validator();
        switch (nullDirection) {
            case UNSPECIFIED:
                nullDirection =
                        validator.config().defaultNullCollation().last(desc(direction))
                                ? RelFieldCollation.NullDirection.LAST
                                : RelFieldCollation.NullDirection.FIRST;
                break;
            default:
                break;
        }

        SqlNode converted = validator.expandOrderExpr(select, orderItem);

        // Scan the select list and order exprs for an identical expression.
        final SelectScope selectScope =
                requireNonNull(
                        validator.getRawSelectScope(select),
                        () -> "getRawSelectScope is not found for " + select);
        int ordinal = -1;
        List<SqlNode> expandedSelectList = selectScope.getExpandedSelectList();
        for (SqlNode selectItem : requireNonNull(expandedSelectList, "expandedSelectList")) {
            ++ordinal;
            if (converted.equalsDeep(stripAs(selectItem), Litmus.IGNORE)) {
                return new RelFieldCollation(ordinal, direction, nullDirection);
            }
        }

        for (SqlNode extraExpr : extraExprs) {
            ++ordinal;
            if (converted.equalsDeep(extraExpr, Litmus.IGNORE)) {
                return new RelFieldCollation(ordinal, direction, nullDirection);
            }
        }

        // TODO:  handle collation sequence
        // TODO: flag expressions as non-standard

        extraExprs.add(converted);
        return new RelFieldCollation(ordinal + 1, direction, nullDirection);
    }

    private static boolean desc(RelFieldCollation.Direction direction) {
        switch (direction) {
            case DESCENDING:
            case STRICTLY_DESCENDING:
                return true;
            default:
                return false;
        }
    }

    @Deprecated // to be removed before 2.0
    protected boolean enableDecorrelation() {
        // disable sub-query decorrelation when needed.
        // e.g. if outer joins are not supported.
        return config.isDecorrelationEnabled();
    }

    protected RelNode decorrelateQuery(RelNode rootRel) {
        if (config.isTopDownGeneralDecorrelationEnabled()) {
            return TopDownGeneralDecorrelator.decorrelateQuery(rootRel, relBuilder);
        }
        return RelDecorrelator.decorrelateQuery(rootRel, relBuilder);
    }

    /**
     * Returns whether to trim unused fields as part of the conversion process.
     *
     * @return Whether to trim unused fields
     */
    @Deprecated // to be removed before 2.0
    public boolean isTrimUnusedFields() {
        return config.isTrimUnusedFields();
    }

    /**
     * Recursively converts a query to a relational expression.
     *
     * @param query Query
     * @param top Whether this query is the top-level query of the statement
     * @param targetRowType Target row type, or null
     * @return Relational expression
     */
    protected RelRoot convertQueryRecursive(
            SqlNode query, boolean top, @Nullable RelDataType targetRowType) {
        final SqlKind kind = query.getKind();
        switch (kind) {
            case SELECT:
                return RelRoot.of(convertSelect((SqlSelect) query, top), kind);
            case INSERT:
                return RelRoot.of(convertInsert((SqlInsert) query), kind);
            case DELETE:
                return RelRoot.of(convertDelete((SqlDelete) query), kind);
            case UPDATE:
                return RelRoot.of(convertUpdate((SqlUpdate) query), kind);
            case MERGE:
                return RelRoot.of(convertMerge((SqlMerge) query), kind);
            case UNION:
            case INTERSECT:
            case EXCEPT:
                return RelRoot.of(convertSetOp((SqlCall) query), kind);
            case WITH:
                return convertWith((SqlWith) query, top);
            case VALUES:
                return RelRoot.of(convertValues((SqlCall) query, targetRowType), kind);
            case FROM_QUERY:
            case PIPE_CALL:
                return convertPipeQuery((SqlPipeQuery) query, top);
            default:
                throw new AssertionError("not a query: " + query);
        }
    }

    private RelNode createUnion(SqlCall call, RelNode left, RelNode right) {
        SqlValidatorNamespace nameSpace = this.validator().getNamespace(call);
        boolean all = all(call);
        if (nameSpace != null) {
            SqlNode enclosingNode = nameSpace.getEnclosingNode();
            if (enclosingNode != null) {
                String name = "";
                if (enclosingNode.getKind() == SqlKind.WITH_ITEM) {
                    name = ((SqlWithItem) enclosingNode).name.getSimple();
                }
                if (RelOptUtil.findTable(right, name) != null) {
                    return this.relBuilder.push(left).push(right).repeatUnion(name, all).build();
                }
            }
        }
        return relBuilder.push(left).push(right).union(all, 2).build();
    }

    /** Converts a query written in pipe syntax. */
    private RelRoot convertPipeQuery(SqlPipeQuery query, boolean top) {
        // Convert the query's surrogate SELECT (see
        // SqlPipeQuery#surrogateSelect), in the scopes that the validator gave
        // the surrogate.
        final PipeNamespace ns = getNamespace(query);
        final SqlSelect select = ns.getSurrogateSelect();
        final SqlValidatorScope selectScope = validator().getWhereScope(select);
        final MeasureScope measureScope = (MeasureScope) validator().getMeasureScope(select);
        final Blackboard bb = createBlackboard(selectScope, null, top);
        bb.pipeQuery = query;
        final Blackboard measureBb = new MeasureBlackboard(measureScope, bb);
        convertSelectImpl(bb, measureBb, select);
        final RelDataType rowType = validator().getValidatedNodeType(query);
        final RelRoot root = RelRoot.of(bb.root(), rowType, query.getKind());
        return top
                ? root.withCollation(bb.pipeCollation)
                : RelRoot.of(root.project(), rowType, query.getKind());
    }

    /**
     * Converts a set operation (UNION, INTERSECT, MINUS) into relational expressions.
     *
     * @param call Call to set operator
     * @return Relational expression
     */
    protected RelNode convertSetOp(SqlCall call) {
        final RelNode left = convertQueryRecursive(call.operand(0), false, null).project();
        final RelNode right = convertQueryRecursive(call.operand(1), false, null).project();
        switch (call.getKind()) {
            case UNION:
                return createUnion(call, left, right);

            case INTERSECT:
                return LogicalIntersect.create(ImmutableList.of(left, right), all(call));

            case EXCEPT:
                return LogicalMinus.create(ImmutableList.of(left, right), all(call));

            default:
                throw Util.unexpected(call.getKind());
        }
    }

    private static boolean all(SqlCall call) {
        return ((SqlSetOperator) call.getOperator()).isAll();
    }

    protected RelNode convertInsert(SqlInsert call) {
        RelOptTable targetTable = getTargetTable(call);

        callStack.push(call);

        final RelDataType targetRowType = requireNonNull(validator().getValidatedNodeType(call));
        RelNode sourceRel = convertQueryRecursive(call.getSource(), true, targetRowType).project();
        RelNode massagedRel = convertColumnList(call, sourceRel);

        callStack.pop();

        return createModify(targetTable, massagedRel);
    }

    /** Creates a relational expression to modify a table or modifiable view. */
    private RelNode createModify(RelOptTable targetTable, RelNode source) {
        final ModifiableTable modifiableTable = targetTable.unwrap(ModifiableTable.class);
        if (modifiableTable != null && modifiableTable == targetTable.unwrap(Table.class)) {
            return modifiableTable.toModificationRel(
                    cluster,
                    targetTable,
                    catalogReader,
                    source,
                    LogicalTableModify.Operation.INSERT,
                    null,
                    null,
                    false);
        }
        final ModifiableView modifiableView = targetTable.unwrap(ModifiableView.class);
        if (modifiableView != null) {
            final Table delegateTable = modifiableView.getTable();
            final RelDataType delegateRowType = delegateTable.getRowType(typeFactory);
            final RelOptTable delegateRelOptTable =
                    RelOptTableImpl.create(
                            null, delegateRowType, delegateTable, modifiableView.getTablePath());
            final RelNode newSource =
                    createSource(targetTable, source, modifiableView, delegateRowType);
            return createModify(delegateRelOptTable, newSource);
        }
        return LogicalTableModify.create(
                targetTable,
                catalogReader,
                source,
                LogicalTableModify.Operation.INSERT,
                null,
                null,
                false);
    }

    /**
     * Wraps a relational expression in the projects and filters implied by a {@link
     * ModifiableView}.
     *
     * <p>The input relational expression is suitable for inserting into the view, and the returned
     * relational expression is suitable for inserting into its delegate table.
     *
     * <p>In principle, the delegate table of a view might be another modifiable view, and if so,
     * the process can be repeated.
     */
    private RelNode createSource(
            RelOptTable targetTable,
            RelNode source,
            ModifiableView modifiableView,
            RelDataType delegateRowType) {
        final ImmutableIntList mapping = modifiableView.getColumnMapping();
        assert mapping.size() == targetTable.getRowType().getFieldCount();

        // For columns represented in the mapping, the expression is just a field
        // reference.
        final Map<Integer, RexNode> projectMap = new HashMap<>();
        final List<RexNode> filters = new ArrayList<>();
        for (int i = 0; i < mapping.size(); i++) {
            int target = mapping.get(i);
            if (target >= 0) {
                projectMap.put(target, RexInputRef.of(i, source.getRowType()));
            }
        }

        // For columns that are not in the mapping, and have a constraint of the
        // form "column = value", the expression is the literal "value".
        //
        // If a column has multiple constraints, the extra ones will become a
        // filter.
        final RexNode constraint = modifiableView.getConstraint(rexBuilder, delegateRowType);
        RelOptUtil.inferViewPredicates(projectMap, filters, constraint);
        final PairList<RexNode, String> projects = PairList.of();
        for (RelDataTypeField field : delegateRowType.getFieldList()) {
            RexNode node = projectMap.get(field.getIndex());
            if (node == null) {
                node = rexBuilder.makeNullLiteral(field.getType());
            }
            projects.add(rexBuilder.ensureType(field.getType(), node, false), field.getName());
        }

        return relBuilder
                .push(source)
                .projectNamed(projects.leftList(), projects.rightList(), false)
                .filter(filters)
                .build();
    }

    private RelOptTable.ToRelContext createToRelContext(List<RelHint> hints) {
        return ViewExpanders.toRelContext(viewExpander, cluster, hints);
    }

    public RelNode toRel(final RelOptTable table, final List<RelHint> hints) {
        final RelNode scan = table.toRel(createToRelContext(hints));

        final InitializerExpressionFactory ief =
                table.maybeUnwrap(InitializerExpressionFactory.class)
                        .orElse(NullInitializerExpressionFactory.INSTANCE);

        boolean hasVirtualFields =
                table.getRowType().getFieldList().stream()
                        .anyMatch(
                                f ->
                                        ief.generationStrategy(table, f.getIndex())
                                                == ColumnStrategy.VIRTUAL);

        if (hasVirtualFields) {
            final RexNode sourceRef = rexBuilder.makeRangeReference(scan);
            final Blackboard bb =
                    createInsertBlackboard(table, sourceRef, table.getRowType().getFieldNames());
            final List<RexNode> list = new ArrayList<>();
            for (RelDataTypeField f : table.getRowType().getFieldList()) {
                final ColumnStrategy strategy = ief.generationStrategy(table, f.getIndex());
                switch (strategy) {
                    case VIRTUAL:
                        list.add(ief.newColumnDefaultValue(table, f.getIndex(), bb));
                        break;
                    default:
                        list.add(
                                rexBuilder.makeInputRef(
                                        scan, RelOptTableImpl.realOrdinal(table, f.getIndex())));
                }
            }
            relBuilder.push(scan);
            relBuilder.project(list);
            final RelNode project = relBuilder.build();
            BiFunction<InitializerContext, RelNode, RelNode> postConversionHook =
                    ief.postExpressionConversionHook();
            if (postConversionHook != null) {
                return postConversionHook.apply(bb, project);
            } else {
                return project;
            }
        }

        return scan;
    }

    protected RelOptTable getTargetTable(SqlNode call) {
        final SqlValidatorNamespace targetNs = getNamespace(call);
        SqlValidatorNamespace namespace;
        if (targetNs.isWrapperFor(SqlValidatorImpl.DmlNamespace.class)) {
            namespace =
                    requireNonNull(
                            targetNs.unwrap(SqlValidatorImpl.DmlNamespace.class), "DmlNamespace");
        } else {
            namespace = targetNs.resolve();
        }
        RelOptTable table = SqlValidatorUtil.getRelOptTable(namespace, catalogReader, null, null);
        return requireNonNull(table, () -> "no table found for " + call);
    }

    /**
     * Creates a source for an INSERT statement.
     *
     * <p>If the column list is not specified, source expressions match target columns in order.
     *
     * <p>If the column list is specified, Source expressions are mapped to target columns by name
     * via targetColumnList, and may not cover the entire target table. So, we'll make up a full
     * row, using a combination of default values and the source expressions provided.
     *
     * @param call Insert expression
     * @param source Source relational expression
     * @return Converted INSERT statement
     */
    protected RelNode convertColumnList(final SqlInsert call, RelNode source) {
        RelDataType sourceRowType = source.getRowType();
        final RexNode sourceRef = rexBuilder.makeRangeReference(sourceRowType, 0, false);
        final List<String> targetColumnNames = new ArrayList<>();
        final List<RexNode> columnExprs = new ArrayList<>();
        collectInsertTargets(call, sourceRef, targetColumnNames, columnExprs);

        final RelOptTable targetTable = getTargetTable(call);
        final RelDataType targetRowType = RelOptTableImpl.realRowType(targetTable);
        final List<RelDataTypeField> targetFields = targetRowType.getFieldList();
        final List<@Nullable RexNode> sourceExps =
                new ArrayList<>(Collections.nCopies(targetFields.size(), null));
        final List<@Nullable String> fieldNames =
                new ArrayList<>(Collections.nCopies(targetFields.size(), null));

        final InitializerExpressionFactory initializerFactory =
                getInitializerFactory(getNamespace(call).getTable());

        // Walk the name list and place the associated value in the
        // expression list according to the ordinal value returned from
        // the table construct, leaving nulls in the list for columns
        // that are not referenced.
        final SqlNameMatcher nameMatcher = catalogReader.nameMatcher();
        for (Pair<String, RexNode> p : Pair.zip(targetColumnNames, columnExprs)) {
            RelDataTypeField field = nameMatcher.field(targetRowType, p.left);
            if (field == null) {
                throw new AssertionError("column " + p.left + " not found");
            }
            sourceExps.set(field.getIndex(), p.right);
        }

        // Lazily create a blackboard that contains all non-generated columns.
        final Supplier<Blackboard> bb =
                () -> createInsertBlackboard(targetTable, sourceRef, targetColumnNames);

        // Walk the expression list and get default values for any columns
        // that were not supplied in the statement. Get field names too.
        for (int i = 0; i < targetFields.size(); ++i) {
            final RelDataTypeField field = targetFields.get(i);
            final String fieldName = field.getName();
            fieldNames.set(i, fieldName);
            RexNode sourceExpression = sourceExps.get(i);
            if (sourceExpression == null || sourceExpression.getKind() == SqlKind.DEFAULT) {
                sourceExpression =
                        initializerFactory.newColumnDefaultValue(targetTable, i, bb.get());
                // bare nulls are dangerous in the wrong hands
                sourceExpression = castNullLiteralIfNeeded(sourceExpression, field.getType());

                sourceExps.set(i, sourceExpression);
            }
        }

        // sourceExps should not contain nulls (see the loop above)
        @SuppressWarnings("NullAway")
        List<RexNode> nonNullExprs = sourceExps;

        return relBuilder.push(source).projectNamed(nonNullExprs, fieldNames, false).build();
    }

    /**
     * Creates a blackboard for translating the expressions of generated columns in an INSERT
     * statement.
     */
    private Blackboard createInsertBlackboard(
            RelOptTable targetTable, RexNode sourceRef, List<String> targetColumnNames) {
        final Map<String, RexNode> nameToNodeMap = new HashMap<>();
        int j = 0;

        // Assign expressions for non-generated columns.
        final List<ColumnStrategy> strategies = targetTable.getColumnStrategies();
        final List<String> targetFields = targetTable.getRowType().getFieldNames();
        for (String targetColumnName : targetColumnNames) {
            final int i = targetFields.indexOf(targetColumnName);
            switch (strategies.get(i)) {
                case STORED:
                case VIRTUAL:
                    break;
                default:
                    nameToNodeMap.put(targetColumnName, rexBuilder.makeFieldAccess(sourceRef, j++));
            }
        }
        return createBlackboard(validator().getEmptyScope(), nameToNodeMap, false);
    }

    private static InitializerExpressionFactory getInitializerFactory(
            @Nullable SqlValidatorTable validatorTable) {
        // We might unwrap a null instead of a InitializerExpressionFactory.
        final Table table = unwrap(validatorTable, Table.class);
        if (table != null) {
            InitializerExpressionFactory f = unwrap(table, InitializerExpressionFactory.class);
            if (f != null) {
                return f;
            }
        }
        return NullInitializerExpressionFactory.INSTANCE;
    }

    private static <T> @Nullable T unwrap(@Nullable Object o, Class<T> clazz) {
        if (o instanceof Wrapper) {
            return ((Wrapper) o).unwrap(clazz);
        }
        return null;
    }

    private RexNode castNullLiteralIfNeeded(RexNode node, RelDataType type) {
        if (!RexLiteral.isNullLiteral(node)) {
            return node;
        }
        return rexBuilder.makeCast(type, node);
    }

    /**
     * Given an INSERT statement, collects the list of names to be populated and the expressions to
     * put in them.
     *
     * @param call Insert statement
     * @param sourceRef Expression representing a row from the source relational expression
     * @param targetColumnNames List of target column names, to be populated
     * @param columnExprs List of expressions, to be populated
     */
    protected void collectInsertTargets(
            SqlInsert call,
            final RexNode sourceRef,
            final List<String> targetColumnNames,
            List<RexNode> columnExprs) {
        final RelOptTable targetTable = getTargetTable(call);
        final RelDataType tableRowType = targetTable.getRowType();
        SqlNodeList targetColumnList = call.getTargetColumnList();
        if (targetColumnList == null) {
            if (validator().config().conformance().isInsertSubsetColumnsAllowed()) {
                final RelDataType targetRowType =
                        typeFactory.createStructType(
                                tableRowType
                                        .getFieldList()
                                        .subList(0, sourceRef.getType().getFieldCount()));
                targetColumnNames.addAll(targetRowType.getFieldNames());
            } else {
                targetColumnNames.addAll(tableRowType.getFieldNames());
            }
        } else {
            for (SqlNode node : targetColumnList) {
                SqlIdentifier id = (SqlIdentifier) node;
                RelDataTypeField field =
                        SqlValidatorUtil.getTargetField(
                                tableRowType, typeFactory, id, catalogReader, targetTable);
                if (field == null) {
                    throw new AssertionError("column " + id + " not found");
                }
                targetColumnNames.add(field.getName());
            }
        }

        final Blackboard bb = createInsertBlackboard(targetTable, sourceRef, targetColumnNames);

        // Next, assign expressions for generated columns.
        final List<ColumnStrategy> strategies = targetTable.getColumnStrategies();
        for (String columnName : targetColumnNames) {
            final int i = tableRowType.getFieldNames().indexOf(columnName);
            final RexNode expr;
            switch (strategies.get(i)) {
                case STORED:
                    final InitializerExpressionFactory f =
                            targetTable
                                    .maybeUnwrap(InitializerExpressionFactory.class)
                                    .orElse(NullInitializerExpressionFactory.INSTANCE);
                    expr = f.newColumnDefaultValue(targetTable, i, bb);
                    break;
                case VIRTUAL:
                    expr = null;
                    break;
                default:
                    expr = requireNonNull(bb.nameToNodeMap, "nameToNodeMap").get(columnName);
            }
            // expr is nullable, however, all the nulls will be removed in the loop below
            columnExprs.add(castNonNull(expr));
        }

        // Remove virtual columns from the list.
        for (int i = 0; i < targetColumnNames.size(); i++) {
            if (columnExprs.get(i) == null) {
                columnExprs.remove(i);
                targetColumnNames.remove(i);
                --i;
            }
        }
    }

    private RelNode convertDelete(SqlDelete call) {
        RelOptTable targetTable = getTargetTable(call);
        final SqlSelect sourceSelect =
                requireNonNull(call.getSourceSelect(), () -> "sourceSelect for " + call);
        RelNode sourceRel = convertSelect(sourceSelect, false);
        return LogicalTableModify.create(
                targetTable,
                catalogReader,
                sourceRel,
                LogicalTableModify.Operation.DELETE,
                null,
                null,
                false);
    }

    private RelNode convertUpdate(SqlUpdate call) {
        final SqlSelect sourceSelect =
                requireNonNull(call.getSourceSelect(), () -> "sourceSelect for " + call);
        final SqlValidatorScope scope = validator().getWhereScope(sourceSelect);
        Blackboard bb = createBlackboard(scope, null, false);

        replaceSubQueries(bb, call, RelOptUtil.Logic.TRUE_FALSE_UNKNOWN);

        RelOptTable targetTable = getTargetTable(call);

        // convert update column list from SqlIdentifier to String
        final List<String> targetColumnNameList = new ArrayList<>();
        final RelDataType targetRowType = targetTable.getRowType();
        for (SqlNode node : call.getTargetColumnList()) {
            SqlIdentifier id = (SqlIdentifier) node;
            RelDataTypeField field =
                    SqlValidatorUtil.getTargetField(
                            targetRowType, typeFactory, id, catalogReader, targetTable);
            if (field == null) {
                throw new AssertionError("column " + id + " not found");
            }
            targetColumnNameList.add(field.getName());
        }

        RelNode sourceRel = convertSelect(sourceSelect, false);
        bb.setRoot(sourceRel, false);

        // `sourceRel` should contain target columns values plus source expressions
        if (sourceRel.getRowType().getFieldCount()
                != targetTable.getRowType().getFieldCount()
                        + call.getSourceExpressionList().size()) {
            throw new AssertionError(
                    "Unexpected source select row type. Select row type should contain both target table "
                            + "columns and set expressions");
        }

        // sourceRel already contains all source expressions. Only create references to those
        // fields.
        List<RexNode> rexExpressionList =
                Util.transform(
                        Util.last(
                                sourceRel.getRowType().getFieldList(), targetColumnNameList.size()),
                        expressionField ->
                                new RexInputRef(
                                        expressionField.getIndex(), expressionField.getType()));

        return LogicalTableModify.create(
                targetTable,
                catalogReader,
                sourceRel,
                LogicalTableModify.Operation.UPDATE,
                targetColumnNameList,
                rexExpressionList,
                false);
    }

    private RelNode convertMerge(SqlMerge call) {
        RelOptTable targetTable = getTargetTable(call);

        // convert update column list from SqlIdentifier to String
        final List<String> targetColumnNameList = new ArrayList<>();
        final RelDataType targetRowType = targetTable.getRowType();
        SqlUpdate updateCall = call.getUpdateCall();
        if (updateCall != null) {
            for (SqlNode node : updateCall.getTargetColumnList()) {
                SqlIdentifier id = (SqlIdentifier) node;
                RelDataTypeField field =
                        SqlValidatorUtil.getTargetField(
                                targetRowType, typeFactory, id, catalogReader, targetTable);
                if (field == null) {
                    throw new AssertionError("column " + id + " not found");
                }
                targetColumnNameList.add(field.getName());
            }
        }

        // replace the projection of the source select with a
        // projection that contains the following:
        // 1) the expressions corresponding to the new insert row (if there is
        //    an insert)
        // 2) all columns from the target table (if there is an update)
        // 3) the set expressions in the update call (if there is an update)

        // first, convert the merge's source select to construct the columns
        // from the target table and the set expressions in the update call
        final SqlSelect sourceSelect =
                requireNonNull(call.getSourceSelect(), () -> "sourceSelect for " + call);
        RelNode mergeSourceRel = convertSelect(sourceSelect, false);

        // The input of the source projection is the join of the source and the
        // target, possibly wrapped by the joins or correlates that expand the
        // sub-queries of the SET expressions. Source fields come first in all of
        // them.
        RelNode mergeInput = mergeSourceRel.getInput(0);
        final SqlNode sourceFrom =
                requireNonNull(sourceSelect.getFrom(), () -> "from for " + sourceSelect);
        final SqlNode sourceRef = ((SqlJoin) sourceFrom).getLeft();
        final SqlValidatorNamespace sourceNamespace =
                requireNonNull(
                        validator().getNamespace(sourceRef), () -> "namespace for " + sourceRef);
        final int nSourceFields = sourceNamespace.getRowType().getFieldCount();
        final Set<CorrelationId> variablesSet =
                new HashSet<>(((LogicalProject) mergeSourceRel).getVariablesSet());

        final List<RexNode> projects = new ArrayList<>();
        final SqlInsert insertCall = call.getInsertCall();
        if (insertCall != null) {
            final Project insertProject = convertMergeInsert(insertCall, mergeInput);
            projects.addAll(insertProject.getProjects());
            mergeInput = insertProject.getInput();
            variablesSet.addAll(insertProject.getVariablesSet());
        }

        if (updateCall != null) {
            final LogicalProject project = (LogicalProject) mergeSourceRel;
            projects.addAll(Util.skip(project.getProjects(), nSourceFields));
        }

        // Keep the correlation variables: the SET expressions and the insert
        // values may contain correlated sub-queries.
        relBuilder.push(mergeInput).project(projects, ImmutableList.of(), false, variablesSet);
        return createMergeModify(targetTable, relBuilder.build(), targetColumnNameList);
    }

    /**
     * Converts the values of the INSERT of a MERGE over {@code mergeInput}, the input of the MERGE
     * source projection.
     *
     * @return A projection whose expressions are the inserted row, in the order of the target
     *     columns; its input starts with the fields of {@code mergeInput}
     */
    private Project convertMergeInsert(SqlInsert insertCall, RelNode mergeInput) {
        final SqlSelect insertSource = (SqlSelect) insertCall.getSource();
        final Blackboard bb =
                createBlackboard(validator().getSelectScope(insertSource), null, false);
        bb.setRoot(mergeInput, true);
        callStack.push(insertCall);
        convertSelectList(bb, bb, insertSource, ImmutableList.of(), ImmutableList.of(), null);
        callStack.pop();
        final Project valuesProject = (Project) bb.root();

        // Order the values by the target columns and add the defaults. The
        // projection is built by RelBuilder on top of the values projection, so
        // it may be the values projection itself (identity), a projection over
        // it, or a projection merged with it (over its input).
        final RelNode columns = convertColumnList(insertCall, valuesProject);
        if (columns == valuesProject) {
            return valuesProject;
        }
        final Project columnsProject = (Project) columns;
        final List<RexNode> exprs;
        if (columnsProject.getInput() == valuesProject) {
            exprs = RelOptUtil.pushPastProject(columnsProject.getProjects(), valuesProject);
        } else if (columnsProject.getInput() == valuesProject.getInput()) {
            exprs = columnsProject.getProjects();
        } else {
            throw new AssertionError(
                    "unexpected input of insert columns: " + columnsProject.getInput());
        }
        return LogicalProject.create(
                valuesProject.getInput(),
                ImmutableList.of(),
                exprs,
                columnsProject.getRowType().getFieldNames(),
                valuesProject.getVariablesSet());
    }

    /**
     * Creates the {@link TableModify} of a MERGE.
     *
     * <p>Like {@link #createModify}, it lets a {@link ModifiableTable} create the node, so a MERGE
     * is converted the same way as an INSERT, UPDATE or DELETE on the same table.
     */
    private RelNode createMergeModify(
            RelOptTable targetTable, RelNode source, List<String> updateColumnList) {
        final ModifiableTable modifiableTable = targetTable.unwrap(ModifiableTable.class);
        if (modifiableTable != null && modifiableTable == targetTable.unwrap(Table.class)) {
            return modifiableTable.toModificationRel(
                    cluster,
                    targetTable,
                    catalogReader,
                    source,
                    TableModify.Operation.MERGE,
                    updateColumnList,
                    null,
                    false);
        }
        return LogicalTableModify.create(
                targetTable,
                catalogReader,
                source,
                TableModify.Operation.MERGE,
                updateColumnList,
                null,
                false);
    }

    /**
     * Converts an identifier into an expression in a given scope. For example, the "empno" in
     * "select empno from emp join dept" becomes "emp.empno".
     */
    private RexNode convertIdentifier(Blackboard bb, SqlIdentifier identifier) {
        // first check for reserved identifiers like CURRENT_USER
        final SqlCall call = bb.getValidator().makeNullaryCall(identifier);
        if (call != null) {
            return bb.convertExpression(call);
        }

        String pv = null;
        if (bb.isPatternVarRef && identifier.names.size() > 1) {
            pv = identifier.names.get(0);
            // Unqualified, or qualified by a non pattern variable, means universal variable "*".
            final SqlValidator validator = bb.getValidator();
            final SqlNode original =
                    validator instanceof SqlValidatorImpl
                            ? ((SqlValidatorImpl) validator).getOriginal(identifier)
                            : identifier;
            final boolean unqualified =
                    original instanceof SqlIdentifier
                            && ((SqlIdentifier) original).names.size() == 1;
            if (unqualified
                    || (bb.scope instanceof MatchRecognizeScope
                            && !((MatchRecognizeScope) bb.scope).getPatternVars().contains(pv))) {
                pv = "*";
            }
        }

        final SqlNode measure = bb.lookupMeasure(identifier);
        if (measure != null) {
            return bb.convertExpression(measure);
        }
        if (bb instanceof MeasureBlackboard) {
            bb = ((MeasureBlackboard) bb).parentBlackboard;
        }

        final SqlQualified qualified = bb.scope.fullyQualify(identifier);
        final Pair<RexNode, @Nullable BiFunction<RexNode, String, RexNode>> e0 =
                bb.lookupExp(qualified);
        RexNode e = e0.left;
        for (String name : qualified.suffix()) {
            if (e == e0.left && e0.right != null) {
                e = e0.right.apply(e, name);
            } else {
                final boolean caseSensitive = true; // name already fully-qualified
                if (identifier.isStar() && bb.scope instanceof MatchRecognizeScope) {
                    e = rexBuilder.makeFieldAccess(e, 0);
                } else {
                    e = rexBuilder.makeFieldAccess(e, name, caseSensitive);
                }
            }
        }
        if (e instanceof RexInputRef) {
            // adjust the type to account for nulls introduced by outer joins
            e = adjustInputRef(bb, (RexInputRef) e);
            if (pv != null) {
                e = RexPatternFieldRef.of(pv, (RexInputRef) e);
            }
        }

        // ----- FLINK MODIFICATION BEGIN -----
        // For nested field access (e.g. b.r.order_id in a LEFT JOIN), the result
        // is a RexFieldAccess (or CAST of one) whose reference RexInputRef still
        // has the pre-join type. Adjust the reference so that field access on a
        // nullable ROW from the non-preserved side produces a nullable type.
        e = adjustFieldAccessInputRef(bb, e);
        // ----- FLINK MODIFICATION END -----

        if (e0.left instanceof RexCorrelVariable) {
            // ----- FLINK MODIFICATION BEGIN -----
            // adjust the type to account for nulls introduced by FlinkRexBuilder#makeFieldAccess
            final RexFieldAccess rfa = adjustRexFieldAccess(e);
            final RexNode prev = bb.mapCorrelateToRex.put(((RexCorrelVariable) e0.left).id, rfa);
            // ----- FLINK MODIFICATION END -----
            assert prev == null;
        }
        return e;
    }

    // ----- FLINK MODIFICATION BEGIN -----
    /**
     * Adjusts the nullability of a nested field access based on the nullability of the enclosing
     * ROW after an outer join. For instance if there are tables
     *
     * <pre>{@code
     * CREATE TABLE orders (order_id BIGINT NOT NULL, PRIMARY KEY (order_id) NOT ENFORCED);
     * CREATE TABLE details (
     *   r ROW<order_id BIGINT NOT NULL, name STRING NOT NULL> NOT NULL,
     *   PRIMARY KEY (r) NOT ENFORCED
     * );
     * }</pre>
     *
     * <p>and then there is a SQL query
     *
     * <pre>{@code
     * SELECT b.r.order_id
     * FROM orders a LEFT JOIN details b ON a.order_id = b.r.order_id
     * }</pre>
     *
     * <p>The field {@code r.order_id} is declared {@code NOT NULL} inside a {@code NOT NULL} ROW.
     * However, in a LEFT JOIN when there is no match on the right side, the entire {@code b} row is
     * null-padded — so {@code b.r} is null, and {@code b.r.order_id} must produce {@code null}.
     *
     * <p>Without this adjustment, the {@link RexFieldAccess} built by {@code convertIdentifier}
     * still carries the pre-join {@link RexInputRef} type ({@code NOT NULL}), so the field access
     * result is also typed as {@code NOT NULL}. At runtime this causes the codegen to read a
     * default value (e.g. {@code -1} for {@code BIGINT}) from the null-padded row instead of {@code
     * null}.
     */
    private RexNode adjustFieldAccessInputRef(Blackboard bb, RexNode e) {
        final RexFieldAccess fieldAccess;
        if (e instanceof RexFieldAccess) {
            fieldAccess = (RexFieldAccess) e;
        } else if (e instanceof RexCall
                && e.getKind() == SqlKind.CAST
                && ((RexCall) e).getOperands().get(0) instanceof RexFieldAccess) {
            fieldAccess = (RexFieldAccess) ((RexCall) e).getOperands().get(0);
        } else {
            return e;
        }

        final RexNode ref = fieldAccess.getReferenceExpr();
        if (!(ref instanceof RexInputRef)) {
            return e;
        }

        final RexNode adjusted = adjustInputRef(bb, (RexInputRef) ref);
        if (adjusted.getType().isNullable() == ref.getType().isNullable()) {
            return e;
        }
        // Rebuild the field access with the adjusted ref and wrap in CAST to nullable type.
        // The CAST is required for Flink codegen to emit null-checking code at runtime.
        final RelDataType nullableFieldType =
                typeFactory.createTypeWithNullability(fieldAccess.getField().getType(), true);
        return rexBuilder.makeCast(
                nullableFieldType,
                rexBuilder.makeFieldAccess(adjusted, fieldAccess.getField().getIndex()));
    }

    private RexFieldAccess adjustRexFieldAccess(RexNode rexNode) {
        // Either RexFieldAccess or CAST of RexFieldAccess to nullable
        assert rexNode instanceof RexFieldAccess
                || rexNode instanceof RexCall
                        && rexNode.getKind() == SqlKind.CAST
                        && ((RexCall) rexNode).getOperands().size() == 1
                        && ((RexCall) rexNode).getOperands().get(0) instanceof RexFieldAccess;

        if (rexNode instanceof RexFieldAccess) {
            return (RexFieldAccess) rexNode;
        } else {
            return (RexFieldAccess) ((RexCall) rexNode).getOperands().get(0);
        }
    }

    // ----- FLINK MODIFICATION END -----

    /**
     * Adjusts the type of a reference to an input field to account for nulls introduced by outer
     * joins; and adjusts the offset to match the physical implementation.
     *
     * @param bb Blackboard
     * @param inputRef Input ref
     * @return Adjusted input ref
     */
    protected RexNode adjustInputRef(Blackboard bb, RexInputRef inputRef) {
        RelDataTypeField field = bb.getRootField(inputRef);
        if (field != null) {
            if (!equalSansNullability(typeFactory, field.getType(), inputRef.getType())) {
                return inputRef;
            }
            return rexBuilder.makeInputRef(field.getType(), inputRef.getIndex());
        }
        return inputRef;
    }

    /**
     * Converts a row constructor into a relational expression.
     *
     * @param bb Blackboard
     * @param rowConstructor Row constructor expression
     * @return Relational expression which returns a single row.
     */
    private RelNode convertRowConstructor(Blackboard bb, SqlCall rowConstructor) {
        checkArgument(isRowConstructor(rowConstructor));
        final List<SqlNode> operands = rowConstructor.getOperandList();
        return convertMultisets(operands, bb);
    }

    private RelNode convertCursor(Blackboard bb, SubQuery subQuery) {
        final SqlCall cursorCall = (SqlCall) subQuery.node;
        assert cursorCall.operandCount() == 1;
        SqlNode query = cursorCall.operand(0);
        RelNode converted = convertQuery(query, false, false).rel;
        int iCursor = bb.cursors.size();
        bb.cursors.add(converted);
        subQuery.expr = new RexInputRef(iCursor, converted.getRowType());
        return converted;
    }

    private RelNode convertMultisets(final List<SqlNode> operands, Blackboard bb) {
        // NOTE: Wael 2/04/05: this implementation is not the most efficient in
        // terms of planning since it generates XOs that can be reduced.
        final List<Object> joinList = new ArrayList<>();
        List<SqlNode> lastList = new ArrayList<>();
        for (int i = 0; i < operands.size(); i++) {
            SqlNode operand = operands.get(i);
            if (!(operand instanceof SqlCall)) {
                lastList.add(operand);
                continue;
            }

            final SqlCall call = (SqlCall) operand;
            final RelNode input;
            switch (call.getKind()) {
                case MULTISET_VALUE_CONSTRUCTOR:
                case ARRAY_VALUE_CONSTRUCTOR:
                    final SqlNodeList list =
                            new SqlNodeList(call.getOperandList(), call.getParserPosition());
                    CollectNamespace nss = getNamespaceOrNull(call);
                    Blackboard usedBb;
                    if (null != nss) {
                        usedBb = createBlackboard(nss.getScope(), null, false);
                    } else {
                        usedBb =
                                createBlackboard(
                                        new ListScope(bb.scope) {
                                            @Override
                                            public SqlNode getNode() {
                                                return call;
                                            }
                                        },
                                        null,
                                        false);
                    }
                    RelDataType multisetType = validator().getValidatedNodeType(call);
                    validator()
                            .setValidatedNodeType(
                                    list,
                                    requireNonNull(
                                            multisetType.getComponentType(),
                                            () ->
                                                    "componentType for multisetType "
                                                            + multisetType));
                    input = convertQueryOrInList(usedBb, list, null);
                    break;
                case MULTISET_QUERY_CONSTRUCTOR:
                case ARRAY_QUERY_CONSTRUCTOR:
                case MAP_QUERY_CONSTRUCTOR:
                    final RelRoot root = convertQuery(call.operand(0), false, true);
                    input = root.project();
                    break;
                default:
                    lastList.add(operand);
                    continue;
            }

            if (!lastList.isEmpty()) {
                joinList.add(lastList);
            }
            lastList = new ArrayList<>();
            relBuilder.push(
                    Collect.create(
                            requireNonNull(input, "input"),
                            call.getKind(),
                            SqlValidatorUtil.alias(call, i)));
            joinList.add(relBuilder.build());
        }

        if (joinList.isEmpty()) {
            joinList.add(lastList);
        }

        for (int i = 0; i < joinList.size(); i++) {
            Object o = joinList.get(i);
            if (o instanceof List) {
                @SuppressWarnings("unchecked")
                List<SqlNode> projectList = (List<SqlNode>) o;
                final List<RexNode> selectList = new ArrayList<>();
                final List<String> fieldNameList = new ArrayList<>();
                for (int j = 0; j < projectList.size(); j++) {
                    SqlNode operand = projectList.get(j);
                    selectList.add(bb.convertExpression(operand));

                    // REVIEW angel 5-June-2005: Use deriveAliasFromOrdinal
                    // instead of deriveAlias to match field names from
                    // SqlRowOperator. Otherwise, get error   Type
                    // 'RecordType(INTEGER EMPNO)' has no field 'EXPR$0' when
                    // doing   select * from unnest(     select multiset[empno]
                    // from sales.emps);

                    fieldNameList.add(SqlUtil.deriveAliasFromOrdinal(j));
                }

                relBuilder
                        .push(LogicalValues.createOneRow(cluster))
                        .projectNamed(selectList, fieldNameList, true);

                joinList.set(i, relBuilder.build());
            }
        }

        RelNode ret = (RelNode) joinList.get(0);
        for (int i = 1; i < joinList.size(); i++) {
            RelNode relNode = (RelNode) joinList.get(i);
            ret =
                    RelFactories.DEFAULT_JOIN_FACTORY.createJoin(
                            ret,
                            relNode,
                            ImmutableList.of(),
                            rexBuilder.makeLiteral(true),
                            ImmutableSet.of(),
                            JoinRelType.INNER,
                            false);
        }
        return ret;
    }

    /**
     * Converts a select-list for an aggregate or non-aggregate query, adding a filter for a QUALIFY
     * clause if present.
     */
    private void convertSelectList(
            Blackboard bb,
            Blackboard measureBb,
            SqlSelect select,
            List<SqlNode> orderExprList,
            List<SqlNode> extraList,
            @Nullable SqlNode qualify) {
        if (qualify != null) {
            // Add the QUALIFY expression to the select-list,
            // convert the extended list,
            // filter by the last field,
            // and remove the last field.
            convertSelectList(
                    bb,
                    measureBb,
                    select,
                    orderExprList,
                    ImmutableList.of(addAlias(qualify, "QualifyExpression")),
                    null);
            bb.setRoot(
                    relBuilder
                            .push(bb.root())
                            .filter(last(relBuilder.fields())) // filter on last column
                            .project(skipLast(relBuilder.fields())) // remove last column
                            .build(),
                    false);
            return;
        }

        if (validator().isAggregate(select)) {
            convertAgg(bb, select, orderExprList, extraList);
        } else {
            convertNonAggregateSelectList(bb, measureBb, select, orderExprList, extraList);
        }
    }

    /** Converts the select-list of a non-aggregate query. */
    private void convertNonAggregateSelectList(
            Blackboard bb,
            Blackboard measureBb,
            SqlSelect select,
            List<SqlNode> orderList,
            List<SqlNode> extraList) {
        final SqlNodeList selectList =
                validator().expandStar(select.getSelectList(), select, false);

        Iterables.concat(selectList, orderList, extraList)
                .forEach(e -> replaceSubQueries(bb, e, RelOptUtil.Logic.TRUE_FALSE_UNKNOWN));

        final List<String> fieldNames = new ArrayList<>();
        final List<RexNode> exprs = new ArrayList<>();
        final Collection<String> aliases = new TreeSet<>();

        // Project any system fields. (Must be done before regular select items,
        // because offsets may be affected.)
        final List<SqlMonotonicity> columnMonotonicityList = new ArrayList<>();
        extraSelectItems(bb, select, exprs, fieldNames, aliases, columnMonotonicityList);

        // Project select clause.
        int i = -1;
        for (SqlNode expr : selectList) {
            ++i;
            final SqlNode measure = SqlValidatorUtil.getMeasure(expr);
            final RexNode e;
            if (measure != null) {
                final RexNode m = measureBb.convertExpression(measure);
                if (m.getType().isMeasure()) {
                    e = m;
                } else {
                    e = rexBuilder.makeCall(SqlInternalOperators.V2M, m);
                }
            } else {
                e = bb.convertExpression(expr);
            }
            exprs.add(e);
            fieldNames.add(deriveAlias(expr, aliases, i));
        }

        // Project extra fields for ORDER BY.
        for (SqlNode expr : orderList) {
            ++i;
            SqlNode expr2 = validator().expandOrderExpr(select, expr);
            exprs.add(bb.convertExpression(expr2));
            fieldNames.add(deriveAlias(expr, aliases, i));
        }

        // Project extra fields for QUALIFY.
        for (SqlNode expr : extraList) {
            ++i;
            exprs.add(bb.convertExpression(expr));
            fieldNames.add(deriveAlias(expr, aliases, i));
        }

        // Project extra fields for the sort keys of a pipe operator's input, if
        // its order is to be kept (see convertFrom) but the operator does not
        // output them.
        if (!bb.pipeInputCollation.getFieldCollations().isEmpty()) {
            final List<RelFieldCollation> fieldCollations = new ArrayList<>();
            for (RelFieldCollation fieldCollation : bb.pipeInputCollation.getFieldCollations()) {
                final int key = fieldCollation.getFieldIndex();
                final RexInputRef ref = rexBuilder.makeInputRef(bb.root(), key);
                int target = exprs.indexOf(ref);
                if (target < 0) {
                    target = exprs.size();
                    exprs.add(ref);
                    fieldNames.add(bb.root().getRowType().getFieldNames().get(key));
                }
                fieldCollations.add(fieldCollation.withFieldIndex(target));
            }
            bb.pipeCollation = RelCollations.of(fieldCollations);
        }

        final List<String> uniqueFieldNames =
                SqlValidatorUtil.uniquify(
                        fieldNames, catalogReader.nameMatcher().isCaseSensitive());

        // Using LogicalProject.create to avoid bloat optimizations in RelBuilder.
        RelNode project =
                LogicalProject.create(
                        bb.root(), ImmutableList.of(), exprs, uniqueFieldNames, ImmutableSet.of());

        final RelNode r;
        final CorrelationUse p = getCorrelationUse(bb, project);
        if (p != null) {
            assert p.r instanceof Project;
            // correlation variables have been normalized in p.r, we should use expressions
            // in p.r instead of the original exprs
            Project project1 = (Project) p.r;
            r =
                    relBuilder
                            .push(bb.root())
                            .projectNamed(
                                    project1.getProjects(),
                                    uniqueFieldNames,
                                    true,
                                    ImmutableSet.of(p.id))
                            .build();
        } else if (bb.pipeQuery != null
                && RexUtil.isIdentity(exprs, bb.root().getRowType())
                && uniqueFieldNames.equals(bb.root().getRowType().getFieldNames())) {
            // No need for an identity Project for each step of a pipeline.
            r = bb.root();
        } else {
            r = relBuilder.push(bb.root()).projectNamed(exprs, uniqueFieldNames, true).build();
        }

        bb.setRoot(r, false);

        assert bb.columnMonotonicities.isEmpty();
        bb.columnMonotonicities.addAll(columnMonotonicityList);
        for (SqlNode selectItem : selectList) {
            bb.columnMonotonicities.add(selectItem.getMonotonicity(bb.scope));
        }
    }

    /**
     * Adds extra select items. The default implementation adds nothing; derived classes may add
     * columns to exprList, nameList, aliasList and columnMonotonicityList.
     *
     * @param bb Blackboard
     * @param select Select statement being translated
     * @param exprList List of expressions in select clause
     * @param nameList List of names, one per column
     * @param aliasList Collection of aliases that have been used already
     * @param columnMonotonicityList List of monotonicity, one per column
     */
    protected void extraSelectItems(
            Blackboard bb,
            SqlSelect select,
            List<RexNode> exprList,
            List<String> nameList,
            Collection<String> aliasList,
            List<SqlMonotonicity> columnMonotonicityList) {}

    private static String deriveAlias(
            final SqlNode node, Collection<String> aliases, final int ordinal) {
        checkArgument(ordinal >= 0);
        String alias = SqlValidatorUtil.alias(node, ordinal);
        if (aliases.contains(alias)) {
            final String aliasBase = alias;
            for (int j = 0; ; j++) {
                alias = aliasBase + j;
                if (!aliases.contains(alias)) {
                    break;
                }
            }
        }
        aliases.add(alias);
        return alias;
    }

    /** Converts a WITH sub-query into a relational expression. */
    public RelRoot convertWith(SqlWith with, boolean top) {
        return convertQuery(with.body, false, top);
    }

    /** Converts a SELECT statement's parse tree into a relational expression. */
    public RelNode convertValues(SqlCall values, @Nullable RelDataType targetRowType) {
        final SqlValidatorScope scope = requireNonNull(validator().getOverScope(values));
        final Blackboard bb = createBlackboard(scope, null, false);
        convertValuesImpl(bb, values, targetRowType);
        return bb.root();
    }

    /**
     * Converts a VALUES clause into a relational expression.
     *
     * <p>Example:
     *
     * <blockquote>
     *
     * <pre>{@code
     * INSERT INTO T(x, y)
     * VALUES (1, 2), (2, DEFAULT)
     * }</pre>
     *
     * </blockquote>
     *
     * @param bb Blackboard
     * @param values Call to SQL VALUES operator
     * @param targetRowType Target row type
     */
    private void convertValuesImpl(
            Blackboard bb, SqlCall values, @Nullable RelDataType targetRowType) {
        // Attempt direct conversion to LogicalValues; if that fails, deal with
        // fancy stuff like sub-queries below.
        RelNode valuesRel =
                convertRowValues(bb, values, values.getOperandList(), true, targetRowType);
        if (valuesRel != null) {
            bb.setRoot(valuesRel, true);
            return;
        }

        final SqlCall insertOp = callStack.peek();
        // resolve presence of default params
        boolean processDefaults = (insertOp != null) && containsDefault(values);

        if (targetRowType == null) {
            RelDataType listType = validator().getValidatedNodeType(values);
            targetRowType = promoteToRowType(typeFactory, listType, null);
        }

        assert insertOp instanceof SqlInsert || !processDefaults : "operation: " + insertOp;

        final InitializerExpressionFactory initializerFactory;
        final RelOptTable targetTable;
        final int[] mapping;
        if (processDefaults) {
            requireNonNull(insertOp, "insertOp");
            requireNonNull(targetRowType, "targetRowType");
            targetTable = getTargetTable(insertOp);
            initializerFactory = getInitializerFactory(getNamespace(insertOp).getTable());
            mapping = processColumnsMapping(targetRowType, targetTable);
        } else {
            initializerFactory = null;
            targetTable = null;
            mapping = null;
        }

        List<RelDataTypeField> fields = targetRowType.getFieldList();
        for (SqlNode rowConstructor : values.getOperandList()) {
            SqlCall newRowConst = (SqlCall) rowConstructor;
            Blackboard tmpBb = createBlackboard(bb.scope, null, false);
            replaceSubQueries(tmpBb, rowConstructor, RelOptUtil.Logic.TRUE_FALSE_UNKNOWN);
            final PairList<RexNode, String> exps = PairList.of();
            Ord.forEach(
                    newRowConst.getOperandList(),
                    (operand, i) -> {
                        RelDataType fieldType = fields.get(i).getType();
                        RexNode def;
                        if (processDefaults
                                && operand.getKind() == SqlKind.DEFAULT
                                && requireNonNull(mapping, "mapping")[i] != -1) {
                            // obtain expression for appropriate default
                            requireNonNull(initializerFactory, "initializerFactory");
                            requireNonNull(targetTable, "targetTable");
                            def =
                                    initializerFactory.newColumnDefaultValue(
                                            targetTable, mapping[i], bb);
                        } else {
                            def = tmpBb.convertExpression(operand);
                        }
                        if (!(def instanceof RexDynamicParam) && !def.getType().equals(fieldType)) {
                            def = rexBuilder.makeCast(operand.getParserPosition(), fieldType, def);
                        }
                        exps.add(def, SqlValidatorUtil.alias(operand, i));
                    });

            RelNode in = (null == tmpBb.root) ? LogicalValues.createOneRow(cluster) : tmpBb.root;
            relBuilder.push(in).project(exps.leftList(), exps.rightList());
        }

        bb.setRoot(relBuilder.union(true, values.getOperandList().size()).build(), true);
    }

    /**
     * Processes names matching between incoming row and appropriate dataset definition. Returns
     * incoming fields positions in relation to dataset representation.
     */
    private static int[] processColumnsMapping(RelDataType targetRowType, RelOptTable targetTable) {
        List<ColumnStrategy> strategies = targetTable.getColumnStrategies();
        List<String> targetFields = targetRowType.getFieldNames();
        List<RelDataTypeField> fields = targetTable.getRowType().getFieldList();

        final int[] mapping = new int[targetFields.size()];
        Arrays.fill(mapping, -1);
        Ord.forEach(
                fields,
                (field, i) -> {
                    if (strategies.get(i) == ColumnStrategy.DEFAULT) {
                        int pos = targetFields.indexOf(field.getName());
                        if (pos != -1) {
                            mapping[pos] = i;
                        }
                    }
                });

        if (mapping.length != targetFields.size()) {
            throw new AssertionError(
                    "Columns partially mapped; src="
                            + targetFields
                            + ", dest="
                            + Util.transform(fields, RelDataTypeField::getName));
        }

        return mapping;
    }

    // ~ Inner Classes ----------------------------------------------------------

    /** A Tuple to remember all calls to Blackboard.register */
    private static class RegisterArgs {
        final RelNode rel;
        final JoinRelType joinType;
        final @Nullable List<RexNode> leftKeys;

        RegisterArgs(RelNode rel, JoinRelType joinType, @Nullable List<RexNode> leftKeys) {
            this.rel = rel;
            this.joinType = joinType;
            this.leftKeys = leftKeys;
        }
    }

    /**
     * Function that can convert a sort specification (expression, direction and null direction) to
     * a target format.
     *
     * @param <R> Target format, such as {@link RexFieldCollation} or {@link RexNode}
     */
    @FunctionalInterface
    interface SortExpressionConverter<R> {
        R convert(
                SqlNode node,
                RelFieldCollation.Direction direction,
                RelFieldCollation.NullDirection nullDirection);
    }

    /** Workspace for translating an individual SELECT statement (or sub-SELECT). */
    protected class Blackboard implements SqlRexContext, SqlVisitor<RexNode>, InitializerContext {
        /** Collection of {@link RelNode} objects which correspond to a SELECT statement. */
        public final SqlValidatorScope scope;

        /**
         * Scope of the query that owns {@link #inputs}. It is {@link #scope}, except in the
         * blackboard of a lambda, which has the inputs of the blackboard that contains the lambda.
         */
        SqlValidatorScope inputScope;

        private final @Nullable Map<String, RexNode> nameToNodeMap;
        public @Nullable RelNode root;

        /**
         * Query written in pipe syntax whose surrogate SELECT this blackboard converts, or null.
         */
        @Nullable SqlPipeQuery pipeQuery;

        /** Order of the rows of a pipe operator's input, in the input's field numbering. */
        RelCollation pipeInputCollation = RelCollations.EMPTY;

        /**
         * Order of the rows of the pipe operator that this blackboard converts, in the field
         * numbering of {@link #root}.
         */
        RelCollation pipeCollation = RelCollations.EMPTY;

        private @Nullable List<RelNode> inputs;
        private final Map<CorrelationId, RexFieldAccess> mapCorrelateToRex = new HashMap<>();
        private List<RegisterArgs> registered = new ArrayList<>();

        private boolean isPatternVarRef = false;

        final List<RelNode> cursors = new ArrayList<>();

        /**
         * List of <code>IN</code> and <code>EXISTS</code> nodes inside this <code>SELECT</code>
         * statement (but not inside sub-queries).
         */
        private final List<SubQuery> subQueryList = new ArrayList<>();

        /** Workspace for building aggregates. */
        @Nullable AggConverter agg;

        /**
         * When converting window aggregate, we need to know if the window is guaranteed to be
         * non-empty.
         */
        @Nullable SqlWindow window;

        /**
         * Project the groupby expressions out of the root of this sub-select. Sub-queries can
         * reference group by expressions projected from the "right" to the sub-query.
         */
        private final Map<RelNode, Map<Integer, Integer>> mapRootRelToFieldProjection =
                new HashMap<>();

        private final List<SqlMonotonicity> columnMonotonicities = new ArrayList<>();

        private final List<RelDataTypeField> systemFieldList = new ArrayList<>();
        final boolean top;

        private final InitializerExpressionFactory initializerExpressionFactory =
                new NullInitializerExpressionFactory();

        /**
         * Creates a Blackboard.
         *
         * @param scope Name-resolution scope for expressions validated within this query. Can be
         *     null if this Blackboard is for a leaf node, say
         * @param nameToNodeMap Map which translates the expression to map a given parameter into,
         *     if translating expressions; null otherwise
         * @param top Whether this is the root of the query
         */
        protected Blackboard(
                @Nullable SqlValidatorScope scope,
                @Nullable Map<String, RexNode> nameToNodeMap,
                boolean top) {
            this.scope = requireNonNull(scope, "scope");
            this.inputScope = this.scope;
            this.nameToNodeMap = nameToNodeMap;
            this.top = top;
        }

        public RelNode root() {
            return requireNonNull(root, "root");
        }

        @Deprecated // to be removed before 2.0
        public SqlValidatorScope scope() {
            return scope;
        }

        public void setPatternVarRef(boolean isVarRef) {
            this.isPatternVarRef = isVarRef;
        }

        public RexNode register(RelNode rel, JoinRelType joinType) {
            return register(rel, joinType, null);
        }

        /**
         * Registers a relational expression.
         *
         * @param rel Relational expression
         * @param joinType Join type
         * @param leftKeys LHS of IN clause, or null for expressions other than IN
         * @return Expression with which to refer to the row (or partial row) coming from this
         *     relational expression's side of the join
         */
        public RexNode register(
                RelNode rel, JoinRelType joinType, @Nullable List<RexNode> leftKeys) {
            requireNonNull(joinType, "joinType");
            registered.add(new RegisterArgs(rel, joinType, leftKeys));
            if (root == null) {
                assert leftKeys == null : "leftKeys must be null";
                setRoot(rel, false);
                return rexBuilder.makeRangeReference(root().getRowType(), 0, false);
            }

            final RexNode joinCond;
            final int origLeftInputCount = root.getRowType().getFieldCount();
            if (leftKeys != null) {
                List<RexNode> newLeftInputExprs = new ArrayList<>();
                for (int i = 0; i < origLeftInputCount; i++) {
                    newLeftInputExprs.add(rexBuilder.makeInputRef(root(), i));
                }

                final List<Integer> leftJoinKeys = new ArrayList<>();
                for (RexNode leftKey : leftKeys) {
                    int index = newLeftInputExprs.indexOf(leftKey);
                    if (index < 0 || joinType == JoinRelType.LEFT) {
                        index = newLeftInputExprs.size();
                        newLeftInputExprs.add(leftKey);
                    }
                    leftJoinKeys.add(index);
                }

                RelNode newLeftInput = relBuilder.push(root()).project(newLeftInputExprs).build();

                // maintain the group by mapping in the new LogicalProject
                Map<Integer, Integer> currentProjection = mapRootRelToFieldProjection.get(root());
                if (currentProjection != null) {
                    mapRootRelToFieldProjection.put(newLeftInput, currentProjection);
                }

                // if the original root rel is a leaf rel, the new root should be a leaf.
                // otherwise the field offset will be wrong.
                setRoot(newLeftInput, leaves.remove(root()) != null);

                // right fields appear after the LHS fields.
                final int rightOffset =
                        root().getRowType().getFieldCount()
                                - newLeftInput.getRowType().getFieldCount();
                final List<Integer> rightKeys =
                        Util.range(rightOffset, rightOffset + leftKeys.size());

                joinCond =
                        RelOptUtil.createEquiJoinCondition(
                                newLeftInput, leftJoinKeys, rel, rightKeys, rexBuilder);
            } else {
                joinCond = rexBuilder.makeLiteral(true);
            }

            int leftFieldCount = root().getRowType().getFieldCount();
            final RelNode join = createJoin(this, root(), rel, joinCond, joinType);

            setRoot(join, false);

            if (leftKeys != null && joinType == JoinRelType.LEFT) {
                final int leftKeyCount = leftKeys.size();
                int rightFieldLength = rel.getRowType().getFieldCount();
                assert leftKeyCount == rightFieldLength - 1;

                final int rexRangeRefLength = leftKeyCount + rightFieldLength;
                final RelDataTypeFactory.Builder builder = typeFactory.builder();
                for (int i = 0; i < rexRangeRefLength; i++) {
                    builder.add(join.getRowType().getFieldList().get(origLeftInputCount + i));
                }

                return rexBuilder.makeRangeReference(builder.build(), origLeftInputCount, false);
            } else {
                return rexBuilder.makeRangeReference(
                        rel.getRowType(), leftFieldCount, joinType.generatesNullsOnRight());
            }
        }

        /**
         * Re-register the {@code registered} with given root node and return the new root node.
         *
         * @param root The given root, never leaf
         * @return new root after the registration
         */
        public RelNode reRegister(RelNode root) {
            setRoot(root, false);
            List<RegisterArgs> registerCopy = registered;
            registered = new ArrayList<>();
            for (RegisterArgs reg : registerCopy) {
                RelNode relNode = reg.rel;
                relBuilder.push(relNode);
                final RelMetadataQuery mq = relBuilder.getCluster().getMetadataQuery();
                final Boolean unique = mq.areColumnsUnique(relBuilder.peek(), ImmutableBitSet.of());
                if (unique == null || !unique) {
                    relBuilder.aggregate(
                            relBuilder.groupKey(),
                            relBuilder.aggregateCall(
                                    SqlStdOperatorTable.SINGLE_VALUE, relBuilder.field(0)));
                }
                register(relBuilder.build(), reg.joinType, reg.leftKeys);
            }
            return requireNonNull(this.root, "root");
        }

        /**
         * Sets a new root relational expression, as the translation process backs its way further
         * up the tree.
         *
         * @param root New root relational expression
         * @param leaf Whether the relational expression is a leaf, that is, derived from an atomic
         *     relational expression such as a table name in the from clause, or the projection on
         *     top of a select-sub-query. In particular, relational expressions derived from JOIN
         *     operators are not leaves, but set expressions are.
         */
        public void setRoot(RelNode root, boolean leaf) {
            setRoot(Collections.singletonList(root), root, root instanceof LogicalJoin);
            if (leaf) {
                leaves.put(root, root.getRowType().getFieldCount());
            }
            this.columnMonotonicities.clear();
        }

        private void setRoot(
                List<RelNode> inputs, @Nullable RelNode root, boolean hasSystemFields) {
            this.inputs = inputs;
            this.root = root;
            this.systemFieldList.clear();
            if (hasSystemFields) {
                this.systemFieldList.addAll(getSystemFields());
            }
        }

        /**
         * Notifies this Blackboard that the root just set using {@link #setRoot(RelNode, boolean)}
         * was derived using dataset substitution.
         *
         * <p>The default implementation is not interested in such notifications, and does nothing.
         *
         * @param datasetName Dataset name
         */
        public void setDataset(@Nullable String datasetName) {}

        void setRoot(List<RelNode> inputs) {
            setRoot(inputs, null, false);
        }

        /**
         * Returns an expression with which to reference a from-list item; throws if not found.
         *
         * @param qualified The alias of the FROM item
         * @return a {@link RexFieldAccess} or {@link RexRangeRef}, never null
         */
        Pair<RexNode, @Nullable BiFunction<RexNode, String, RexNode>> lookupExp(
                SqlQualified qualified) {
            if (nameToNodeMap != null && qualified.prefixLength == 1) {
                RexNode node = nameToNodeMap.get(qualified.identifier.names.get(0));
                if (node != null) {
                    return Pair.of(node, null);
                }
                // If the identifier is not found in nameToNodeMap and the current scope
                // is a lambda scope, fall through to standard scope resolution to allow
                // external references (e.g., t2.v in a JOIN ON lambda expression).
                if (!(scope instanceof SqlLambdaScope)) {
                    throw new AssertionError(
                            "Unknown identifier '"
                                    + qualified.identifier
                                    + "' encountered while expanding expression");
                }
            }
            final SqlNameMatcher nameMatcher =
                    scope.getValidator().getCatalogReader().nameMatcher();
            final SqlValidatorScope.ResolvedImpl resolved = new SqlValidatorScope.ResolvedImpl();
            scope.resolve(qualified.prefix(), nameMatcher, false, resolved);
            if (resolved.count() != 1) {
                throw new AssertionError(
                        "no unique expression found for "
                                + qualified
                                + "; count is "
                                + resolved.count());
            }
            final SqlValidatorScope.Resolve resolve = resolved.only();
            final RelDataType rowType = resolve.rowType();

            // Found in current query's from list.  Find which from item.
            // We assume that the order of the from clause items has been
            // preserved.
            final SqlValidatorScope ancestorScope = resolve.scope;
            final boolean isParent = ancestorScope != inputScope;
            if ((inputs != null) && !isParent) {
                // For a ListScope, use the row types of the scope's children, not the
                // leaves of the inputs: the leaves can include sub-queries that were
                // joined to the inputs (see convertInnerJoinWithSubQueries)
                final RexNode node;
                if (ancestorScope instanceof ListScope) {
                    node =
                            makeChildReference(
                                    (ListScope) ancestorScope, resolve.path.steps().get(0).i);
                } else {
                    final LookupContext rels =
                            new LookupContext(this, inputs, systemFieldList.size());
                    final int i = resolve.path.steps().get(0).i;
                    if (readsPipeInput(ancestorScope)) {
                        // The scope's children are the input's tables.
                        int offset = rels.findRel(0).getValue();
                        for (int j = 0; j < i; j++) {
                            offset +=
                                    ((ListScope) requireNonNull(ancestorScope, "ancestorScope"))
                                            .getChildren()
                                            .get(j)
                                            .getRowType()
                                            .getFieldCount();
                        }
                        node = rexBuilder.makeRangeReference(rowType, offset, false);
                    } else {
                        node = lookup(i, rels);
                    }
                }
                return Pair.of(
                        node,
                        (e, fieldName) -> {
                            final RelDataTypeField field =
                                    requireNonNull(
                                            rowType.getField(fieldName, true, false),
                                            () -> "field " + fieldName);
                            return rexBuilder.makeFieldAccess(e, field.getIndex());
                        });
            } else {
                // We're referencing a relational expression which has not been
                // converted yet. This occurs when from items are correlated,
                // e.g. "select from emp as emp join emp.getDepts() as dept".
                // Create a temporary expression.
                DeferredLookup lookup = new DeferredLookup(this, qualified.identifier.names.get(0));
                final CorrelationId correlId = cluster.createCorrel();
                mapCorrelToDeferred.put(correlId, lookup);
                if (resolve.path.steps().get(0).i < 0) {
                    return Pair.of(rexBuilder.makeCorrel(rowType, correlId), null);
                } else {
                    final RelDataTypeFactory.Builder builder = typeFactory.builder();
                    final ListScope ancestorScope1 =
                            (ListScope) requireNonNull(resolve.scope, "resolve.scope");
                    final ImmutableMap.Builder<String, Integer> fields = ImmutableMap.builder();
                    int i = 0;
                    int offset = 0;
                    for (SqlValidatorNamespace c : ancestorScope1.getChildren()) {
                        if (ancestorScope1.isChildNullable(i)) {
                            for (final RelDataTypeField f : c.getRowType().getFieldList()) {
                                builder.add(
                                        f.getName(),
                                        typeFactory.createTypeWithNullability(f.getType(), true));
                            }
                        } else {
                            builder.addAll(c.getRowType().getFieldList());
                        }
                        if (i == resolve.path.steps().get(0).i) {
                            for (RelDataTypeField field : c.getRowType().getFieldList()) {
                                fields.put(field.getName(), field.getIndex() + offset);
                            }
                        }
                        ++i;
                        offset += c.getRowType().getFieldCount();
                    }
                    final RexNode c = rexBuilder.makeCorrel(builder.uniquify().build(), correlId);
                    final ImmutableMap<String, Integer> fieldMap = fields.build();
                    return Pair.of(
                            c,
                            (e, fieldName) -> {
                                final int j =
                                        requireNonNull(
                                                fieldMap.get(fieldName),
                                                () -> "field " + fieldName);
                                return rexBuilder.makeFieldAccess(e, j);
                            });
                }
            }
        }

        /**
         * Sets the root to the rel of a pipe operator's input. The scope's children are then the
         * input's tables, which all read that one rel; see {@link #lookupExp}. The rel may also
         * have trailing columns that hold sort keys of its {@code collation}.
         */
        void setPipeInput(RelNode input, RelCollation collation) {
            setRoot(input, true);
            pipeInputCollation = collation;
        }

        /**
         * Creates an expression with which to reference the expression whose offset in its
         * from-list is {@code offset}.
         */
        RexNode lookup(int offset, LookupContext lookupContext) {
            Map.Entry<RelNode, Integer> pair = lookupContext.findRel(offset);
            return rexBuilder.makeRangeReference(
                    pair.getKey().getRowType(), pair.getValue(), false);
        }

        /** Creates an expression referencing child {@code index} of {@code scope}. */
        RexNode makeChildReference(ListScope scope, int index) {
            final List<SqlValidatorNamespace> children = scope.getChildren();
            // Skip the system fields and the children before it, as in getCorrelationUse
            int offset = systemFieldList.size();
            for (int j = 0; j < index; j++) {
                offset += children.get(j).getRowType().getFieldCount();
            }
            return rexBuilder.makeRangeReference(children.get(index).getRowType(), offset, false);
        }

        @Nullable RelDataTypeField getRootField(RexInputRef inputRef) {
            List<RelNode> inputs = this.inputs;
            if (inputs == null) {
                return null;
            }
            int fieldOffset = inputRef.getIndex();
            for (RelNode input : inputs) {
                RelDataType rowType = input.getRowType();
                if (fieldOffset < rowType.getFieldCount()) {
                    return rowType.getFieldList().get(fieldOffset);
                }
                fieldOffset -= rowType.getFieldCount();
            }
            return null;
        }

        public void flatten(
                List<RelNode> rels,
                int systemFieldCount,
                int[] start,
                BiConsumer<RelNode, Integer> relOffsetList) {
            for (RelNode rel : rels) {
                if (leaves.containsKey(rel)) {
                    relOffsetList.accept(rel, start[0]);
                    start[0] += leaves.get(rel);
                } else if (rel instanceof LogicalMatch) {
                    relOffsetList.accept(rel, start[0]);
                    start[0] += rel.getRowType().getFieldCount();
                } else {
                    if (rel instanceof LogicalJoin || rel instanceof LogicalAggregate) {
                        start[0] += systemFieldCount;
                    }
                    flatten(rel.getInputs(), systemFieldCount, start, relOffsetList);
                }
            }
        }

        void registerSubQuery(SqlNode node, RelOptUtil.Logic logic) {
            for (SubQuery subQuery : subQueryList) {
                // Compare the reference to make sure the matched node has
                // exact scope where it belongs.
                if (node == subQuery.node) {
                    return;
                }
            }
            subQueryList.add(new SubQuery(node, logic));
        }

        @Nullable SubQuery getSubQuery(SqlNode expr) {
            for (SubQuery subQuery : subQueryList) {
                // Compare the reference to make sure the matched node has
                // exact scope where it belongs.
                if (expr == subQuery.node) {
                    return subQuery;
                }
            }

            return null;
        }

        ImmutableList<RelNode> retrieveCursors() {
            try {
                return ImmutableList.copyOf(cursors);
            } finally {
                cursors.clear();
            }
        }

        @Override
        public RexNode convertExpression(SqlNode expr) {
            final RexNode rex = convertExpression0(expr);
            // Convert arithmetic to checked arithmetic if needed
            return checkedConverter == null ? rex : rex.accept(checkedConverter);
        }

        private RexNode convertExpression0(SqlNode expr) {
            // If we're in aggregation mode and this is an expression in the
            // GROUP BY clause, return a reference to the field.
            AggConverter agg = this.agg;
            if (agg != null) {
                final SqlNode expandedGroupExpr = validator().expand(expr, scope);
                final int ref = agg.lookupGroupExpr(expandedGroupExpr);
                if (ref >= 0) {
                    return rexBuilder.makeInputRef(root(), ref);
                }

                if (expr instanceof SqlCall) {
                    final RexNode rex = agg.lookupAggregates((SqlCall) expr);
                    if (rex != null) {
                        return rex;
                    }
                }

                final RexNode rex = agg.lookupMeasure(expandedGroupExpr);
                if (rex != null) {
                    return rex;
                }
            }

            // Allow the derived class chance to override the standard
            // behavior for special kinds of expressions.
            RexNode rex = convertExtendedExpression(expr, this);
            if (rex != null) {
                return rex;
            }

            // Sub-queries and OVER expressions are not like ordinary
            // expressions.
            final SqlKind kind = expr.getKind();
            final SubQuery subQuery;
            if (!config.isExpand()) {
                final SqlCall call;
                final SqlNode query;
                final RelRoot root;
                switch (kind) {
                    case IN:
                    case NOT_IN:
                    case SOME:
                    case ALL:
                        call = (SqlCall) expr;
                        query = call.operand(1);
                        if (!(query instanceof SqlNodeList)) {
                            root = convertQueryRecursive(query, false, null);
                            final ImmutableList<RexNode> list =
                                    convertInKeys(this, call.operand(0));
                            RelNode rel = root.rel;
                            // Fix the correlation namespaces and de-duplicate the correlation
                            // variables.
                            CorrelationUse correlationUse = getCorrelationUse(this, root.rel);
                            if (correlationUse != null) {
                                rel = correlationUse.r;
                            }
                            return createSubquery(kind, rel, list, call);
                        }
                        break;

                    case EXISTS:
                        call = (SqlCall) expr;
                        query = Iterables.getOnlyElement(call.getOperandList());
                        root = convertQueryRecursive(query, false, null);
                        RelNode rel = root.rel;
                        // Fix the correlation namespaces and de-duplicate the correlation
                        // variables.
                        CorrelationUse correlationUse = getCorrelationUse(this, root.rel);
                        if (correlationUse != null) {
                            rel = correlationUse.r;
                        }

                        while (rel instanceof Project
                                || rel instanceof Sort
                                        && ((Sort) rel).fetch == null
                                        && ((Sort) rel).offset == null) {
                            rel = ((SingleRel) rel).getInput();
                        }
                        return RexSubQuery.exists(rel);

                    case UNIQUE:
                        call = (SqlCall) expr;
                        query = Iterables.getOnlyElement(call.getOperandList());
                        root = convertQueryRecursive(query, false, null);
                        return RexSubQuery.unique(root.rel);

                    case SCALAR_QUERY:
                        call = (SqlCall) expr;
                        query = Iterables.getOnlyElement(call.getOperandList());
                        root = convertQueryRecursive(query, false, null);
                        rel = root.rel;
                        // Fix the correlation namespaces and de-duplicate the correlation
                        // variables.
                        correlationUse = getCorrelationUse(this, root.rel);
                        if (correlationUse != null) {
                            rel = correlationUse.r;
                        }
                        return RexSubQuery.scalar(rel);

                    case ARRAY_QUERY_CONSTRUCTOR:
                        call = (SqlCall) expr;
                        query = Iterables.getOnlyElement(call.getOperandList());
                        // let top=true to make the query be top-level query,
                        // then ORDER BY will be reserved.
                        root = convertQuery(query, false, true);
                        return RexSubQuery.array(root.project());

                    case MAP_QUERY_CONSTRUCTOR:
                        call = (SqlCall) expr;
                        query = Iterables.getOnlyElement(call.getOperandList());
                        root = convertQuery(query, false, true);
                        return RexSubQuery.map(root.project());

                    case MULTISET_QUERY_CONSTRUCTOR:
                        call = (SqlCall) expr;
                        query = Iterables.getOnlyElement(call.getOperandList());
                        root = convertQuery(query, false, true);
                        return RexSubQuery.multiset(root.project());

                    default:
                        break;
                }
            }

            switch (kind) {
                case SOME:
                case ALL:
                case UNIQUE:
                    if (config.isExpand()) {
                        throw new RuntimeException(kind + " is only supported if expand = false");
                    }
                // fall through
                case CURSOR:
                case IN:
                case NOT_IN:
                    subQuery = getSubQuery(expr);
                    if (subQuery == null && (kind == SqlKind.SOME || kind == SqlKind.ALL)) {
                        break;
                    }
                    requireNonNull(subQuery, "subQuery");
                    rex = requireNonNull(subQuery.expr);
                    return StandardConvertletTable.castToValidatedType(
                            expr.getParserPosition(), expr, rex, validator(), rexBuilder, false);

                case SELECT:
                case EXISTS:
                case SCALAR_QUERY:
                case ARRAY_QUERY_CONSTRUCTOR:
                case MAP_QUERY_CONSTRUCTOR:
                case MULTISET_QUERY_CONSTRUCTOR:
                    subQuery = requireNonNull(getSubQuery(expr));
                    rex = requireNonNull(subQuery.expr);

                    if (((kind == SqlKind.SCALAR_QUERY) || (kind == SqlKind.EXISTS))
                            && isConvertedSubq(rex)) {
                        // scalar sub-query or EXISTS has been converted to a
                        // constant
                        return rex;
                    }

                    // The indicator column is the last field of the sub-query.
                    RexNode fieldAccess =
                            rexBuilder.makeFieldAccess(rex, rex.getType().getFieldCount() - 1);

                    // The indicator column will be nullable if it comes from
                    // the null-generating side of the join. For EXISTS, add an
                    // "IS TRUE" check so that the result is "BOOLEAN NOT NULL".
                    if (fieldAccess.getType().isNullable() && kind == SqlKind.EXISTS) {
                        fieldAccess =
                                rexBuilder.makeCall(
                                        expr.getParserPosition(),
                                        SqlStdOperatorTable.IS_NOT_NULL,
                                        fieldAccess);
                    }
                    return fieldAccess;

                case OVER:
                    return convertOver(this, expr);

                case LAMBDA:
                    return convertLambda(this, expr);

                default:
                    // fall through
            }

            // Apply standard conversions.
            rex = expr.accept(this);
            return requireNonNull(rex, "rex");
        }

        /**
         * Converts an item in an ORDER BY clause inside a window (OVER) clause, extracting DESC,
         * NULLS LAST and NULLS FIRST flags first.
         */
        @Deprecated // to be removed before 2.0
        public RexFieldCollation convertSortExpression(
                SqlNode expr,
                RelFieldCollation.Direction direction,
                RelFieldCollation.NullDirection nullDirection) {
            return convertSortExpression(
                    expr, direction, nullDirection, this::sortToRexFieldCollation);
        }

        /**
         * Handles an item in an ORDER BY clause, passing using a converter function to produce the
         * final result.
         */
        <R> R convertSortExpression(
                SqlNode expr,
                RelFieldCollation.Direction direction,
                RelFieldCollation.NullDirection nullDirection,
                SortExpressionConverter<R> converter) {
            switch (expr.getKind()) {
                case DESCENDING:
                    return convertSortExpression(
                            ((SqlCall) expr).operand(0),
                            RelFieldCollation.Direction.DESCENDING,
                            nullDirection,
                            converter);
                case NULLS_LAST:
                    return convertSortExpression(
                            ((SqlCall) expr).operand(0),
                            direction,
                            RelFieldCollation.NullDirection.LAST,
                            converter);
                case NULLS_FIRST:
                    return convertSortExpression(
                            ((SqlCall) expr).operand(0),
                            direction,
                            RelFieldCollation.NullDirection.FIRST,
                            converter);
                default:
                    return converter.convert(expr, direction, nullDirection);
            }
        }

        // Only used by deprecated method "convertSortExpression", and will be
        // removed with that method.
        private RexFieldCollation sortToRexFieldCollation(
                SqlNode expr,
                RelFieldCollation.Direction direction,
                RelFieldCollation.NullDirection nullDirection) {
            final Set<SqlKind> flags = EnumSet.noneOf(SqlKind.class);
            if (direction == RelFieldCollation.Direction.DESCENDING) {
                flags.add(SqlKind.DESCENDING);
            }
            switch (nullDirection) {
                case UNSPECIFIED:
                    final RelFieldCollation.NullDirection nullDefaultDirection =
                            validator().config().defaultNullCollation().last(desc(direction))
                                    ? RelFieldCollation.NullDirection.LAST
                                    : RelFieldCollation.NullDirection.FIRST;
                    if (nullDefaultDirection != direction.defaultNullDirection()) {
                        SqlKind nullDirectionSqlKind =
                                validator().config().defaultNullCollation().last(desc(direction))
                                        ? SqlKind.NULLS_LAST
                                        : SqlKind.NULLS_FIRST;
                        flags.add(nullDirectionSqlKind);
                    }
                    break;
                case FIRST:
                    flags.add(SqlKind.NULLS_FIRST);
                    break;
                case LAST:
                    flags.add(SqlKind.NULLS_LAST);
                    break;
                default:
                    break;
            }
            return new RexFieldCollation(convertExpression(expr), flags);
        }

        private RexNode sortToRex(
                SqlNode expr,
                RelFieldCollation.Direction direction,
                RelFieldCollation.NullDirection nullDirection) {
            RexNode node = convertExpression(expr);
            final boolean desc = direction == RelFieldCollation.Direction.DESCENDING;
            if (desc) {
                node = relBuilder.desc(node);
            }
            if (nullDirection == RelFieldCollation.NullDirection.UNSPECIFIED) {
                final NullCollation nullCollation = validator().config().defaultNullCollation();
                final boolean nullsLast = nullCollation.last(desc);
                final boolean nullsFirst = !nullsLast;
                if (!NullCollation.HIGH.isDefaultOrder(nullsFirst, desc)) {
                    nullDirection =
                            nullsLast
                                    ? RelFieldCollation.NullDirection.LAST
                                    : RelFieldCollation.NullDirection.FIRST;
                }
            }
            if (nullDirection == RelFieldCollation.NullDirection.FIRST) {
                node = relBuilder.nullsFirst(node);
            }
            if (nullDirection == RelFieldCollation.NullDirection.LAST) {
                node = relBuilder.nullsLast(node);
            }
            return node;
        }

        /**
         * Determines whether a RexNode corresponds to a sub-query that's been converted to a
         * constant.
         *
         * @param rex the expression to be examined
         * @return true if the expression is a dynamic parameter, a literal, or a literal that is
         *     being cast
         */
        private boolean isConvertedSubq(RexNode rex) {
            if ((rex instanceof RexLiteral) || (rex instanceof RexDynamicParam)) {
                return true;
            }
            if (rex instanceof RexCall) {
                RexCall call = (RexCall) rex;
                if (call.getOperator() == SqlStdOperatorTable.CAST) {
                    RexNode operand = call.getOperands().get(0);
                    if (operand instanceof RexLiteral) {
                        return true;
                    }
                }
            }
            return false;
        }

        @Override
        public boolean hasEmptyGroup() {
            if (agg != null) {
                return SqlValidatorUtil.hasEmptyGroup(agg.groupExprs);
            }
            if (window != null) {
                return !window.isAlwaysNonEmpty();
            }
            return false;
        }

        @Override
        public RexBuilder getRexBuilder() {
            return rexBuilder;
        }

        @Override
        public SqlNode validateExpression(RelDataType rowType, SqlNode expr) {
            return SqlValidatorUtil.validateExprWithRowType(
                            catalogReader.nameMatcher().isCaseSensitive(),
                            opTab,
                            typeFactory,
                            rowType,
                            expr)
                    .left;
        }

        @Override
        public RexRangeRef getSubQueryExpr(SqlCall call) {
            final SubQuery subQuery = requireNonNull(getSubQuery(call));
            return (RexRangeRef) requireNonNull(subQuery.expr, () -> "subQuery.expr for " + call);
        }

        @Override
        public RelDataTypeFactory getTypeFactory() {
            return typeFactory;
        }

        @Override
        public InitializerExpressionFactory getInitializerExpressionFactory() {
            return initializerExpressionFactory;
        }

        @Override
        public SqlValidator getValidator() {
            return validator();
        }

        @Override
        public RexNode convertLiteral(SqlLiteral literal) {
            return exprConverter.convertLiteral(this, literal);
        }

        public RexNode convertInterval(SqlIntervalQualifier intervalQualifier) {
            return exprConverter.convertInterval(this, intervalQualifier);
        }

        @Override
        public RexNode visit(SqlLiteral literal) {
            return exprConverter.convertLiteral(this, literal);
        }

        @Override
        public RexNode visit(SqlCall call) {
            if (agg != null) {
                final SqlOperator op = call.getOperator();
                if (window == null
                        && (op.isAggregator()
                                || op.getKind() == SqlKind.FILTER
                                || op.getKind() == SqlKind.WITHIN_DISTINCT
                                || op.getKind() == SqlKind.WITHIN_GROUP)) {
                    return requireNonNull(
                            agg.lookupAggregates(call),
                            () -> "agg.lookupAggregates for call " + call);
                }
            }
            // ----- FLINK MODIFICATION BEGIN -----
            final SqlCall permutedCall =
                    new FlinkSqlCallBinding(validator(), scope, call).permutedCall();
            final RelDataType typeIfKnown = validator().getValidatedNodeTypeIfKnown(call);
            if (typeIfKnown != null) {
                // Argument permutation should not affect the output type,
                // reset it if it was known. Otherwise, the type inference would be called twice
                // when converting to RexNode.
                validator().setValidatedNodeType(permutedCall, typeIfKnown);
            }
            return exprConverter.convertCall(this, permutedCall);
            // ----- FLINK MODIFICATION END -----
        }

        @Override
        public RexNode visit(SqlNodeList nodeList) {
            throw new UnsupportedOperationException();
        }

        @Override
        public RexNode visit(SqlIdentifier id) {
            return convertIdentifier(this, id);
        }

        @Override
        public RexNode visit(SqlDataTypeSpec type) {
            throw new UnsupportedOperationException();
        }

        @Override
        public RexNode visit(SqlDynamicParam param) {
            return convertDynamicParam(param);
        }

        @Override
        public RexNode visit(SqlIntervalQualifier intervalQualifier) {
            return convertInterval(intervalQualifier);
        }

        public List<SqlMonotonicity> getColumnMonotonicities() {
            return columnMonotonicities;
        }

        public @Nullable SqlNode lookupMeasure(SqlIdentifier identifier) {
            return null;
        }
    }

    /** Creates an sub-query of type {@code IN, NOT IN, SOME, or ALL}. */
    private RexNode createSubquery(
            SqlKind kind, RelNode rel, ImmutableList<RexNode> list, @Nullable SqlCall call) {
        switch (kind) {
            case IN:
                return RexSubQuery.in(rel, list);
            case NOT_IN:
                return rexBuilder.makeCall(SqlStdOperatorTable.NOT, RexSubQuery.in(rel, list));
            case SOME:
                assert call != null;
                return RexSubQuery.some(rel, list, (SqlQuantifyOperator) call.getOperator());
            case ALL:
                assert call != null;
                return rexBuilder.makeCall(
                        SqlStdOperatorTable.NOT,
                        RexSubQuery.some(
                                rel, list, negate((SqlQuantifyOperator) call.getOperator())));
            default:
                throw new AssertionError(kind);
        }
    }

    private static SqlQuantifyOperator negate(SqlQuantifyOperator operator) {
        assert operator.kind == SqlKind.ALL;
        return SqlStdOperatorTable.some(operator.comparisonKind.negateNullSafe());
    }

    /** Deferred lookup. */
    private static class DeferredLookup {
        final Blackboard bb;
        final String originalRelName;

        DeferredLookup(Blackboard bb, String originalRelName) {
            this.bb = bb;
            this.originalRelName = originalRelName;
        }

        RexFieldAccess getFieldAccess(CorrelationId name) {
            return requireNonNull(
                    bb.mapCorrelateToRex.get(name), () -> "Correlation " + name + " is not found");
        }
    }

    /**
     * Shuttle that rewrites correlation field accesses to use projected field indices when
     * correlation references aggregated relations.
     */
    private static class CorrelationFieldMappingShuttle extends RelHomogeneousShuttle {
        private final RexBuilder rexBuilder;
        private final CorrelationId targetCorrelId;
        private final RelDataType newCorrelRowType;
        private final Map<Pair<CorrelationId, Integer>, Integer> fieldMapping;

        CorrelationFieldMappingShuttle(
                RexBuilder rexBuilder,
                CorrelationId targetCorrelId,
                RelDataType newCorrelRowType,
                Map<Pair<CorrelationId, Integer>, Integer> fieldMapping) {
            this.rexBuilder = rexBuilder;
            this.targetCorrelId = targetCorrelId;
            this.newCorrelRowType = newCorrelRowType;
            this.fieldMapping = fieldMapping;
        }

        @Override
        public RelNode visit(RelNode other) {
            return super.visit(other)
                    .accept(
                            new RexShuttle() {
                                @Override
                                public RexNode visitFieldAccess(RexFieldAccess fieldAccess) {
                                    if (fieldAccess.getReferenceExpr()
                                            instanceof RexCorrelVariable) {
                                        RexCorrelVariable correlVar =
                                                (RexCorrelVariable) fieldAccess.getReferenceExpr();
                                        if (correlVar.id.equals(targetCorrelId)) {
                                            Integer newIndex =
                                                    fieldMapping.get(
                                                            Pair.of(
                                                                    correlVar.id,
                                                                    fieldAccess
                                                                            .getField()
                                                                            .getIndex()));
                                            if (newIndex != null) {
                                                return rexBuilder.makeFieldAccess(
                                                        rexBuilder.makeCorrel(
                                                                newCorrelRowType, correlVar.id),
                                                        newIndex);
                                            }
                                        }
                                    }
                                    return super.visitFieldAccess(fieldAccess);
                                }

                                @Override
                                public RexNode visitSubQuery(RexSubQuery subQuery) {
                                    final RelNode r =
                                            subQuery.rel.accept(
                                                    CorrelationFieldMappingShuttle.this);
                                    return super.visitSubQuery(
                                            r == subQuery.rel ? subQuery : subQuery.clone(r));
                                }
                            });
        }
    }

    /** A default implementation of SubQueryConverter that does no conversion. */
    private static class NoOpSubQueryConverter implements SubQueryConverter {
        @Override
        public boolean canConvertSubQuery() {
            return false;
        }

        @Override
        public RexNode convertSubQuery(
                SqlCall subQuery,
                SqlToRelConverter parentConverter,
                boolean isExists,
                boolean isExplain) {
            throw new IllegalArgumentException();
        }
    }

    /** Context to find a relational expression to a field offset. */
    private static class LookupContext {
        private final PairList<RelNode, Integer> relOffsetList = PairList.of();

        /**
         * Creates a LookupContext with multiple input relational expressions.
         *
         * @param bb Context for translating this sub-query
         * @param rels Relational expressions
         * @param systemFieldCount Number of system fields
         */
        LookupContext(Blackboard bb, List<RelNode> rels, int systemFieldCount) {
            bb.flatten(rels, systemFieldCount, new int[] {0}, relOffsetList::add);
        }

        /**
         * Returns the relational expression with a given offset, and the ordinal in the combined
         * row of its first field.
         *
         * <p>For example, in {@code Emp JOIN Dept}, findRel(1) returns the relational expression
         * for {@code Dept} and offset 6 (because {@code Emp} has 6 fields, therefore the first
         * field of {@code Dept} is field 6.
         *
         * @param offset Offset of relational expression in FROM clause
         * @return Relational expression and the ordinal of its first field
         */
        Map.Entry<RelNode, Integer> findRel(int offset) {
            return relOffsetList.get(offset);
        }
    }

    /**
     * Shuttle which walks over a tree of {@link RexNode}s and applies 'over' to all agg functions.
     *
     * <p>This is necessary because the returned expression is not necessarily a call to an agg
     * function. For example,
     *
     * <blockquote>
     *
     * <code>AVG(x)</code>
     *
     * </blockquote>
     *
     * <p>becomes
     *
     * <blockquote>
     *
     * <code>SUM(x) / COUNT(x)</code>
     *
     * </blockquote>
     *
     * <p>Any aggregate functions are converted to calls to the internal <code>
     * $Histogram</code> aggregation function and accessors such as <code>
     * $HistogramMin</code>; for example,
     *
     * <blockquote>
     *
     * <code>MIN(x), MAX(x)</code>
     *
     * </blockquote>
     *
     * <p>are converted to
     *
     * <blockquote>
     *
     * <code>$HistogramMin($Histogram(x)),
     * $HistogramMax($Histogram(x))</code>
     *
     * </blockquote>
     *
     * <p>Common sub-expression elimination will ensure that only one histogram is computed.
     */
    private class HistogramShuttle extends RexShuttle {
        /**
         * Whether to convert calls to MIN(x) to HISTOGRAM_MIN(HISTOGRAM(x)). Histograms allow
         * rolling computation, but require more space.
         */
        static final boolean ENABLE_HISTOGRAM_AGG = false;

        private final ImmutableList<RexNode> partitionKeys;
        private final ImmutableList<RexNode> orderKeys;
        private final RexWindowBound lowerBound;
        private final RexWindowBound upperBound;
        private final RexWindowExclusion exclude;
        private final boolean rows;
        private final boolean allowPartial;
        private final boolean distinct;
        private final boolean ignoreNulls;

        HistogramShuttle(
                ImmutableList<RexNode> partitionKeys,
                ImmutableList<RexNode> orderKeys,
                boolean rows,
                RexWindowBound lowerBound,
                RexWindowBound upperBound,
                RexWindowExclusion exclude,
                boolean allowPartial,
                boolean distinct,
                boolean ignoreNulls) {
            this.partitionKeys = partitionKeys;
            this.orderKeys = orderKeys;
            this.lowerBound = lowerBound;
            this.upperBound = upperBound;
            this.exclude = exclude;
            this.rows = rows;
            this.allowPartial = allowPartial;
            this.distinct = distinct;
            this.ignoreNulls = ignoreNulls;
        }

        @Override
        public RexNode visitCall(RexCall call) {
            final SqlOperator op = call.getOperator();
            if (!(op instanceof SqlAggFunction)) {
                return super.visitCall(call);
            }
            final SqlAggFunction aggOp = (SqlAggFunction) op;
            final RelDataType type = call.getType();
            List<RexNode> exprs = call.getOperands();

            SqlFunction histogramOp = !ENABLE_HISTOGRAM_AGG ? null : getHistogramOp(aggOp);

            if (histogramOp != null) {
                final RelDataType histogramType = computeHistogramType(type);

                // Replace original expression with CAST of not one
                // of the supported types
                if (histogramType != type) {
                    exprs = new ArrayList<>(exprs);
                    exprs.set(
                            0,
                            rexBuilder.makeCast(
                                    call.getParserPosition(), histogramType, exprs.get(0)));
                }

                RexNode over =
                        relBuilder
                                .aggregateCall(
                                        call.getParserPosition(),
                                        SqlStdOperatorTable.HISTOGRAM_AGG,
                                        exprs)
                                .distinct(distinct)
                                .ignoreNulls(ignoreNulls)
                                .over()
                                .partitionBy(partitionKeys)
                                .orderBy(orderKeys)
                                .let(
                                        c ->
                                                rows
                                                        ? c.rowsBetween(lowerBound, upperBound)
                                                        : c.rangeBetween(lowerBound, upperBound))
                                .exclude(exclude)
                                .allowPartial(allowPartial)
                                .toRex();

                RexNode histogramCall =
                        rexBuilder.makeCall(
                                call.getParserPosition(),
                                histogramType,
                                histogramOp,
                                ImmutableList.of(over));

                // If needed, post Cast result back to original
                // type.
                if (histogramType != type) {
                    histogramCall =
                            rexBuilder.makeCast(call.getParserPosition(), type, histogramCall);
                }

                return histogramCall;
            } else {
                boolean nullWhenCountZero = aggOp == SqlStdOperatorTable.SUM && type.isNullable();
                return relBuilder
                        .aggregateCall(call.getParserPosition(), aggOp, exprs)
                        .distinct(distinct)
                        .ignoreNulls(ignoreNulls)
                        .over()
                        .partitionBy(partitionKeys)
                        .orderBy(orderKeys)
                        .let(
                                c ->
                                        rows
                                                ? c.rowsBetween(lowerBound, upperBound)
                                                : c.rangeBetween(lowerBound, upperBound))
                        .exclude(exclude)
                        .allowPartial(allowPartial)
                        .nullWhenCountZero(nullWhenCountZero)
                        .toRex();
            }
        }

        /**
         * Returns the histogram operator corresponding to a given aggregate function.
         *
         * <p>For example, <code>getHistogramOp
         * ({@link SqlStdOperatorTable#MIN}}</code> returns {@link
         * SqlStdOperatorTable#HISTOGRAM_MIN}.
         *
         * @param aggFunction An aggregate function
         * @return Its histogram function, or null
         */
        @Nullable SqlFunction getHistogramOp(SqlAggFunction aggFunction) {
            if (aggFunction == SqlStdOperatorTable.MIN) {
                return SqlStdOperatorTable.HISTOGRAM_MIN;
            } else if (aggFunction == SqlStdOperatorTable.MAX) {
                return SqlStdOperatorTable.HISTOGRAM_MAX;
            } else if (aggFunction == SqlStdOperatorTable.FIRST_VALUE) {
                return SqlStdOperatorTable.HISTOGRAM_FIRST_VALUE;
            } else if (aggFunction == SqlStdOperatorTable.LAST_VALUE) {
                return SqlStdOperatorTable.HISTOGRAM_LAST_VALUE;
            } else {
                return null;
            }
        }

        /**
         * Returns the type for a histogram function. It is either the actual type or an an
         * approximation to it.
         */
        private RelDataType computeHistogramType(RelDataType type) {
            if (isExactNumeric(type) && type.getSqlTypeName() != SqlTypeName.BIGINT) {
                return typeFactory.createSqlType(SqlTypeName.BIGINT);
            } else if (isApproximateNumeric(type) && type.getSqlTypeName() != SqlTypeName.DOUBLE) {
                return typeFactory.createSqlType(SqlTypeName.DOUBLE);
            } else {
                return type;
            }
        }
    }

    /** A sub-query, whether it needs to be translated using 2- or 3-valued logic. */
    private static class SubQuery {
        final SqlNode node;
        final RelOptUtil.Logic logic;
        @Nullable RexNode expr;

        private SubQuery(SqlNode node, RelOptUtil.Logic logic) {
            this.node = node;
            this.logic = logic;
        }
    }

    /**
     * Visitor that looks for an SqlIdentifier inside a tree of {@link SqlNode} objects and return
     * {@link Boolean#TRUE} when it finds one.
     */
    public static class SqlIdentifierFinder implements SqlVisitor<Boolean> {

        @Override
        public Boolean visit(SqlCall sqlCall) {
            return sqlCall.getOperandList().stream().anyMatch(sqlNode -> sqlNode.accept(this));
        }

        @Override
        public Boolean visit(SqlNodeList nodeList) {
            return nodeList.stream().anyMatch(sqlNode -> sqlNode.accept(this));
        }

        @Override
        public Boolean visit(SqlIdentifier identifier) {
            return true;
        }

        @Override
        public Boolean visit(SqlLiteral literal) {
            return false;
        }

        @Override
        public Boolean visit(SqlDataTypeSpec type) {
            return false;
        }

        @Override
        public Boolean visit(SqlDynamicParam param) {
            return false;
        }

        @Override
        public Boolean visit(SqlIntervalQualifier intervalQualifier) {
            return false;
        }
    }

    /** Visitor that collects all aggregate functions in a {@link SqlNode} tree. */
    private static class AggregateFinder extends SqlBasicVisitor<@Nullable Void> {
        final List<SqlNode> list = new ArrayList<>();
        final List<SqlNode> filterList = new ArrayList<>();
        final List<SqlNode> distinctList = new ArrayList<>();
        final List<SqlNode> orderList = new ArrayList<>();

        @Override
        public @Nullable Void visit(SqlCall call) {
            // ignore window aggregates and ranking functions (associated with OVER operator)
            if (call.getOperator().getKind() == SqlKind.OVER) {
                return null;
            }

            if (call.getOperator().getKind() == SqlKind.FILTER) {
                // the WHERE in a FILTER must be tracked too so we can call replaceSubQueries on it.
                // see https://issues.apache.org/jira/browse/CALCITE-1910
                final SqlNode aggCall = call.getOperandList().get(0);
                final SqlNode whereCall = call.getOperandList().get(1);
                list.add(aggCall);
                filterList.add(whereCall);
                return null;
            }

            if (call.getOperator().getKind() == SqlKind.WITHIN_DISTINCT) {
                final SqlNode aggCall = call.getOperandList().get(0);
                final SqlNodeList distinctList = (SqlNodeList) call.getOperandList().get(1);
                list.add(aggCall);
                this.distinctList.addAll(distinctList);
                return null;
            }

            if (call.getOperator().getKind() == SqlKind.WITHIN_GROUP) {
                final SqlNode aggCall = call.getOperandList().get(0);
                final SqlNodeList orderList = (SqlNodeList) call.getOperandList().get(1);
                list.add(aggCall);
                this.orderList.addAll(orderList);
                return null;
            }

            if (call.getOperator().isAggregator()) {
                list.add(call);
                return null;
            }

            // Don't traverse into sub-queries, even if they contain aggregate
            // functions.
            if (call instanceof SqlSelect) {
                return null;
            }

            return call.getOperator().acceptCall(this, call);
        }
    }

    /** Use of a row as a correlating variable by a given relational expression. */
    private static class CorrelationUse {
        private final CorrelationId id;
        private final ImmutableBitSet requiredColumns;

        /** The relational expression that uses the variable. */
        private final RelNode r;

        CorrelationUse(CorrelationId id, ImmutableBitSet requiredColumns, RelNode r) {
            this.id = id;
            this.requiredColumns = requiredColumns;
            this.r = r;
        }
    }

    /** Returns a default {@link Config}. */
    public static Config config() {
        return CONFIG;
    }

    /**
     * Interface to define the configuration for a SqlToRelConverter. Provides methods to set each
     * configuration option.
     *
     * @see SqlToRelConverter#CONFIG
     */
    @Value.Immutable(singleton = false)
    public interface Config {
        /**
         * Returns the {@code decorrelationEnabled} option. Controls whether to disable sub-query
         * decorrelation when needed. e.g. if outer joins are not supported.
         */
        @Value.Default
        default boolean isDecorrelationEnabled() {
            return true;
        }

        /** Sets {@link #isDecorrelationEnabled()}. */
        Config withDecorrelationEnabled(boolean decorrelationEnabled);

        /** Returns whether to use the top-down general decorrelator. */
        @Value.Default
        default boolean isTopDownGeneralDecorrelationEnabled() {
            return false;
        }

        /** Sets {@link #isTopDownGeneralDecorrelationEnabled()}. */
        Config withTopDownGeneralDecorrelationEnabled(boolean topDownGeneralDecorrelationEnabled);

        /**
         * Returns the {@code trimUnusedFields} option. Controls whether to trim unused fields as
         * part of the conversion process.
         */
        @Value.Default
        default boolean isTrimUnusedFields() {
            return false;
        }

        /** Sets {@link #isTrimUnusedFields()}. */
        Config withTrimUnusedFields(boolean trimUnusedFields);

        /**
         * Returns the {@code createValuesRel} option. Controls whether instances of {@link
         * org.apache.calcite.rel.logical.LogicalValues} are generated. These may not be supported
         * by all physical implementations.
         */
        @Value.Default
        default boolean isCreateValuesRel() {
            return true;
        }

        /** Sets {@link #isCreateValuesRel()}. */
        Config withCreateValuesRel(boolean createValuesRel);

        /**
         * Returns the {@code explain} option. Describes whether the current statement is part of an
         * EXPLAIN PLAN statement.
         */
        @Value.Default
        default boolean isExplain() {
            return false;
        }

        /** Sets {@link #isExplain()}. */
        Config withExplain(boolean explain);

        /**
         * Returns the {@code expand} option. Controls whether to expand sub-queries. If false (the
         * default), each sub-query becomes a {@link org.apache.calcite.rex.RexSubQuery}.
         *
         * <p>Setting {@code expand} to true is deprecated. Expansion still works, but there will be
         * less development effort in that area.
         */
        @Value.Default
        default boolean isExpand() {
            return false;
        }

        /**
         * Sets {@link #isExpand()}.
         *
         * <p>Expansion is deprecated. We recommend that you do not call this method, and use the
         * default value of {@link #isExpand()}, false.
         */
        Config withExpand(boolean expand);

        /**
         * Returns the {@code inSubQueryThreshold} option, default {@link
         * #DEFAULT_IN_SUB_QUERY_THRESHOLD}. Controls the list size threshold under which {@link
         * #convertInToOr} is used. Lists of this size or greater will instead be converted to use a
         * join against an inline table ({@link org.apache.calcite.rel.logical.LogicalValues})
         * rather than a predicate. A threshold of 0 forces usage of an inline table in all cases; a
         * threshold of {@link Integer#MAX_VALUE} forces usage of OR in all cases.
         */
        @Value.Default
        default int getInSubQueryThreshold() {
            return DEFAULT_IN_SUB_QUERY_THRESHOLD;
        }

        /** Sets {@link #getInSubQueryThreshold()}. */
        Config withInSubQueryThreshold(int threshold);

        /**
         * Returns whether to remove Sort operator for a sub-query if the Sort has no offset and
         * fetch limit attributes. Because the remove does not change the semantics, in many cases
         * this is a promotion. Default is true.
         */
        @Value.Default
        default boolean isRemoveSortInSubQuery() {
            return true;
        }

        /** Sets {@link #isRemoveSortInSubQuery()}. */
        Config withRemoveSortInSubQuery(boolean removeSortInSubQuery);

        /**
         * Returns the factory to create {@link RelBuilder}, never null. Default is {@link
         * RelFactories#LOGICAL_BUILDER}.
         */
        RelBuilderFactory getRelBuilderFactory();

        /** Sets {@link #getRelBuilderFactory()}. */
        Config withRelBuilderFactory(RelBuilderFactory factory);

        /**
         * Returns a function that takes a {@link RelBuilder.Config} and returns another. Default is
         * the identity function.
         */
        UnaryOperator<RelBuilder.Config> getRelBuilderConfigTransform();

        /**
         * Sets {@link #getRelBuilderConfigTransform()}.
         *
         * @see #addRelBuilderConfigTransform
         */
        Config withRelBuilderConfigTransform(UnaryOperator<RelBuilder.Config> transform);

        /** Adds a transform to {@link #getRelBuilderConfigTransform()}. */
        default Config addRelBuilderConfigTransform(UnaryOperator<RelBuilder.Config> transform) {
            return withRelBuilderConfigTransform(
                    getRelBuilderConfigTransform().andThen(transform)::apply);
        }

        /**
         * Returns the hint strategies used to decide how the hints are propagated to the relational
         * expressions. Default is {@link HintStrategyTable#EMPTY}.
         */
        HintStrategyTable getHintStrategyTable();

        /** Sets {@link #getHintStrategyTable()}. */
        Config withHintStrategyTable(HintStrategyTable hintStrategyTable);

        /**
         * Whether add {@link SqlStdOperatorTable#JSON_TYPE_OPERATOR} for between json functions.
         */
        @Value.Default
        default boolean isAddJsonTypeOperatorEnabled() {
            return true;
        }

        /** Sets {@link #isAddJsonTypeOperatorEnabled()}. */
        Config withAddJsonTypeOperatorEnabled(boolean addJsonTypeOperatorEnabled);
    }

    /**
     * Used to find nested json functions, and add {@link SqlStdOperatorTable#JSON_TYPE_OPERATOR} to
     * nested json output.
     */
    private class NestedJsonFunctionRelRewriter extends RelShuttleImpl {

        @Override
        public RelNode visit(LogicalProject project) {
            final Set<Integer> jsonInputFields = findJsonInputs(project.getInput());
            final Set<Integer> requiredJsonFieldsFromParent =
                    stack.isEmpty()
                            ? Collections.emptySet()
                            : requiredJsonOutputFromParent(stack.getLast());

            final List<RexNode> originalProjections = project.getProjects();
            final ImmutableList.Builder<RexNode> newProjections = ImmutableList.builder();
            JsonFunctionRexRewriter rexRewriter = new JsonFunctionRexRewriter(jsonInputFields);
            for (int i = 0; i < originalProjections.size(); ++i) {
                if (requiredJsonFieldsFromParent.contains(i)) {
                    newProjections.add(rexRewriter.forceChildJsonType(originalProjections.get(i)));
                } else {
                    newProjections.add(originalProjections.get(i).accept(rexRewriter));
                }
            }

            RelNode newInput = project.getInput().accept(this);
            return LogicalProject.create(
                    newInput,
                    project.getHints(),
                    newProjections.build(),
                    project.getRowType().getFieldNames(),
                    project.getVariablesSet());
        }

        private Set<Integer> requiredJsonOutputFromParent(RelNode relNode) {
            if (!(relNode instanceof Aggregate)) {
                return Collections.emptySet();
            }
            final Aggregate aggregate = (Aggregate) relNode;
            final List<AggregateCall> aggregateCalls = aggregate.getAggCallList();
            final ImmutableSet.Builder<Integer> result = ImmutableSet.builder();
            for (final AggregateCall call : aggregateCalls) {
                if (call.getAggregation() == SqlStdOperatorTable.JSON_OBJECTAGG) {
                    result.add(call.getArgList().get(1));
                } else if (call.getAggregation() == SqlStdOperatorTable.JSON_ARRAYAGG) {
                    result.add(call.getArgList().get(0));
                }
            }
            return result.build();
        }

        private Set<Integer> findJsonInputs(RelNode relNode) {
            if (!(relNode instanceof Aggregate)) {
                return Collections.emptySet();
            }
            final Aggregate aggregate = (Aggregate) relNode;
            final List<AggregateCall> aggregateCalls = aggregate.getAggCallList();
            final ImmutableSet.Builder<Integer> result = ImmutableSet.builder();
            for (int i = 0; i < aggregateCalls.size(); ++i) {
                final AggregateCall call = aggregateCalls.get(i);
                if (call.getAggregation() == SqlStdOperatorTable.JSON_OBJECTAGG
                        || call.getAggregation() == SqlStdOperatorTable.JSON_ARRAYAGG) {
                    result.add(aggregate.getGroupCount() + i);
                }
            }
            return result.build();
        }
    }

    /** Used to rewrite json functions which is nested. */
    private class JsonFunctionRexRewriter extends RexShuttle {

        private final Set<Integer> jsonInputFields;

        JsonFunctionRexRewriter(Set<Integer> jsonInputFields) {
            this.jsonInputFields = jsonInputFields;
        }

        @Override
        public RexNode visitCall(RexCall call) {
            if (call.getOperator() == SqlStdOperatorTable.JSON_OBJECT) {
                final ImmutableList.Builder<RexNode> builder = ImmutableList.builder();
                for (int i = 0; i < call.operands.size(); ++i) {
                    if ((i & 1) == 0 && i != 0) {
                        builder.add(forceChildJsonType(call.operands.get(i)));
                    } else {
                        builder.add(call.operands.get(i));
                    }
                }
                return rexBuilder.makeCall(
                        call.getParserPosition(), SqlStdOperatorTable.JSON_OBJECT, builder.build());
            }
            if (call.getOperator() == SqlStdOperatorTable.JSON_ARRAY) {
                final ImmutableList.Builder<RexNode> builder = ImmutableList.builder();
                builder.add(call.operands.get(0));
                for (int i = 1; i < call.operands.size(); ++i) {
                    builder.add(forceChildJsonType(call.operands.get(i)));
                }
                return rexBuilder.makeCall(
                        call.getParserPosition(), SqlStdOperatorTable.JSON_ARRAY, builder.build());
            }
            return super.visitCall(call);
        }

        private RexNode forceChildJsonType(RexNode rexNode) {
            final RexNode childResult = rexNode.accept(this);
            if (isJsonResult(rexNode)) {
                return rexBuilder.makeCall(SqlStdOperatorTable.JSON_TYPE_OPERATOR, childResult);
            }
            return childResult;
        }

        private boolean isJsonResult(RexNode rexNode) {
            if (rexNode instanceof RexCall) {
                final RexCall call = (RexCall) rexNode;
                final SqlOperator operator = call.getOperator();
                return operator == SqlStdOperatorTable.JSON_OBJECT
                        || operator == SqlStdOperatorTable.JSON_ARRAY
                        || operator == SqlStdOperatorTable.JSON_VALUE;
            } else if (rexNode instanceof RexInputRef) {
                final RexInputRef inputRef = (RexInputRef) rexNode;
                return jsonInputFields.contains(inputRef.getIndex());
            }
            return false;
        }
    }

    /** Blackboard for converting measure expressions. */
    private class MeasureBlackboard extends Blackboard {
        private final MeasureScope measureScope;
        private final Blackboard parentBlackboard;

        MeasureBlackboard(MeasureScope measureScope, Blackboard bb) {
            super(measureScope, bb.nameToNodeMap, bb.top);
            this.measureScope = measureScope;
            this.parentBlackboard = bb;
        }

        @Override
        public @Nullable SqlNode lookupMeasure(SqlIdentifier identifier) {
            if (identifier.isSimple()) {
                return measureScope.lookupMeasure(identifier.getSimple());
            }
            return super.lookupMeasure(identifier);
        }
    }

    /** Visitor for {@link #convertMatchRecognize(Blackboard, SqlMatchRecognize)}. */
    private class PatternVarVisitor extends SqlBasicVisitor<@Nullable RexNode> {
        private final Set<String> patternVarsSet;

        PatternVarVisitor(Set<String> patternVarsSet) {
            this.patternVarsSet = patternVarsSet;
        }

        @Override
        public RexNode visit(SqlCall call) {
            List<SqlNode> operands = call.getOperandList();
            List<RexNode> newOperands = new ArrayList<>();
            for (SqlNode node : operands) {
                RexNode arg = requireNonNull(node.accept(this), node::toString);
                newOperands.add(arg);
            }
            return rexBuilder.makeCall(
                    call.getParserPosition(),
                    validator().getUnknownType(),
                    call.getOperator(),
                    newOperands);
        }

        @Override
        public RexNode visit(SqlIdentifier id) {
            assert id.isSimple();
            patternVarsSet.add(id.getSimple());
            return rexBuilder.makeLiteral(id.getSimple());
        }

        @Override
        public RexNode visit(SqlLiteral literal) {
            if (literal instanceof SqlNumericLiteral) {
                return rexBuilder.makeExactLiteral(BigDecimal.valueOf(literal.intValue(true)));
            } else {
                return rexBuilder.makeLiteral(literal.booleanValue());
            }
        }
    }
}
