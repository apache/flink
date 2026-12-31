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
package org.apache.calcite.sql.validate;

import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.planner.calcite.FlinkSqlCallBinding;
import org.apache.flink.table.planner.functions.sql.ml.SqlVectorSearchTableFunction;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;
import org.apache.calcite.annotations.Contract;
import org.apache.calcite.annotations.RequiresNonNull;
import org.apache.calcite.linq4j.Ord;
import org.apache.calcite.linq4j.function.Functions;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.prepare.Prepare;
import org.apache.calcite.rel.type.DynamicRecordType;
import org.apache.calcite.rel.type.RelCrossType;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.rel.type.RelRecordType;
import org.apache.calcite.rel.type.TimeFrame;
import org.apache.calcite.rel.type.TimeFrameSet;
import org.apache.calcite.rel.type.TimeFrames;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexPatternFieldRef;
import org.apache.calcite.rex.RexVisitor;
import org.apache.calcite.runtime.CalciteContextException;
import org.apache.calcite.runtime.CalciteException;
import org.apache.calcite.runtime.Feature;
import org.apache.calcite.runtime.PairList;
import org.apache.calcite.runtime.Resources;
import org.apache.calcite.schema.ColumnStrategy;
import org.apache.calcite.schema.Table;
import org.apache.calcite.schema.impl.ModifiableViewTable;
import org.apache.calcite.sql.JoinConditionType;
import org.apache.calcite.sql.JoinType;
import org.apache.calcite.sql.SqlAccessEnum;
import org.apache.calcite.sql.SqlAccessType;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.SqlAsOperator;
import org.apache.calcite.sql.SqlAsofJoin;
import org.apache.calcite.sql.SqlBasicCall;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlCallBinding;
import org.apache.calcite.sql.SqlCycleClause;
import org.apache.calcite.sql.SqlDataTypeSpec;
import org.apache.calcite.sql.SqlDelete;
import org.apache.calcite.sql.SqlDynamicParam;
import org.apache.calcite.sql.SqlExplain;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlInsert;
import org.apache.calcite.sql.SqlIntervalLiteral;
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
import org.apache.calcite.sql.SqlOverOperator;
import org.apache.calcite.sql.SqlPipeCall;
import org.apache.calcite.sql.SqlPipeInput;
import org.apache.calcite.sql.SqlPipeQuery;
import org.apache.calcite.sql.SqlPivot;
import org.apache.calcite.sql.SqlSampleSpec;
import org.apache.calcite.sql.SqlSearchClause;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlSelectKeyword;
import org.apache.calcite.sql.SqlSnapshot;
import org.apache.calcite.sql.SqlStarExclude;
import org.apache.calcite.sql.SqlStarReplace;
import org.apache.calcite.sql.SqlSyntax;
import org.apache.calcite.sql.SqlTableFunction;
import org.apache.calcite.sql.SqlUnknownLiteral;
import org.apache.calcite.sql.SqlUnpivot;
import org.apache.calcite.sql.SqlUnresolvedFunction;
import org.apache.calcite.sql.SqlUpdate;
import org.apache.calcite.sql.SqlUtil;
import org.apache.calcite.sql.SqlWindow;
import org.apache.calcite.sql.SqlWindowTableFunction;
import org.apache.calcite.sql.SqlWith;
import org.apache.calcite.sql.SqlWithItem;
import org.apache.calcite.sql.TableCharacteristic;
import org.apache.calcite.sql.fun.SqlCase;
import org.apache.calcite.sql.fun.SqlInternalOperators;
import org.apache.calcite.sql.fun.SqlRowOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.AssignableOperandTypeChecker;
import org.apache.calcite.sql.type.OperandTypes;
import org.apache.calcite.sql.type.ReturnTypes;
import org.apache.calcite.sql.type.SqlOperandTypeChecker;
import org.apache.calcite.sql.type.SqlOperandTypeInference;
import org.apache.calcite.sql.type.SqlTypeCoercionRule;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.sql.util.IdPair;
import org.apache.calcite.sql.util.SqlBasicVisitor;
import org.apache.calcite.sql.util.SqlShuttle;
import org.apache.calcite.sql.util.SqlVisitor;
import org.apache.calcite.sql.validate.implicit.TypeCoercion;
import org.apache.calcite.util.BitString;
import org.apache.calcite.util.Bug;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.calcite.util.ImmutableIntList;
import org.apache.calcite.util.ImmutableNullableList;
import org.apache.calcite.util.Litmus;
import org.apache.calcite.util.Optionality;
import org.apache.calcite.util.Pair;
import org.apache.calcite.util.Static;
import org.apache.calcite.util.Util;
import org.apache.calcite.util.trace.CalciteTrace;
import org.apiguardian.api.API;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;

import java.math.BigDecimal;
import java.util.AbstractList;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Calendar;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static java.util.Collections.emptyList;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.joining;
import static org.apache.calcite.linq4j.Nullness.castNonNull;
import static org.apache.calcite.linq4j.Ord.forEach;
import static org.apache.calcite.sql.SqlUtil.stripAs;
import static org.apache.calcite.sql.type.NonNullableAccessors.getCharset;
import static org.apache.calcite.sql.type.NonNullableAccessors.getCollation;
import static org.apache.calcite.sql.validate.SqlNonNullableAccessors.getCondition;
import static org.apache.calcite.sql.validate.SqlNonNullableAccessors.getMatchCondition;
import static org.apache.calcite.sql.validate.SqlNonNullableAccessors.getTable;
import static org.apache.calcite.util.Static.RESOURCE;
import static org.apache.calcite.util.Util.first;

/**
 * Default implementation of {@link SqlValidator}, the class was copied over because of
 * CALCITE-4554.
 *
 * <p>Lines 240 ~ 243, Flink improves error message for functions without appropriate arguments in
 * handleUnresolvedFunction.
 *
 * <p>Lines 2127 ~ 2141, Flink improves error message for functions without appropriate arguments in
 * handleUnresolvedFunction at {@link SqlValidatorImpl#handleUnresolvedFunction}.
 *
 * <p>Lines 2396 ~ 2407
 *
 * <p>Lines 2563 ~ 2565, CALCITE-7471 should be removed after upgrading Calcite to 1.42.0.
 *
 * <p>Lines 2679 ~ 2698, CALCITE-7217, CALCITE-7312 should be removed after upgrading Calcite to
 * 1.42.0.
 *
 * <p>Lines 2729 ~ 2747, set the correct scope for VECTOR_SEARCH.
 *
 * <p>Lines 4320 ~ 4324, 7183 ~ 7189 Flink improves Optimize the retrieval of sub-operands in
 * SqlCall when using NamedParameters at {@link SqlValidatorImpl#checkRollUp}.
 *
 * <p>Lines 5913 ~ 5919, FLINK-24352 Add null check for temporal table check on SqlSnapshot.
 *
 * <p>Lines 6330-6345, CALCITE-7538 should be removed after upgrading Calcite to 1.42.0.
 *
 * <p>Lines 6355-6357, CALCITE-7466 should be removed after upgrading Calcite to 1.42.0.
 *
 * <p>Lines 6411-6413, CALCITE-7470 should be removed after upgrading Calcite to 1.42.0.
 *
 * <p>Lines 7274-7282, Added in FLINK-39695 (backport of CALCITE-6764): propagate parent record
 * nullability to nested fields.
 *
 * <p>Lines 8150-8173, CALCITE-7486 should be removed after upgrading Calcite to 1.42.0.
 *
 * <p>Lines 8220-8237, CALCITE-7486 should be removed after upgrading Calcite to 1.42.0.
 *
 * <p>Lines 8282-8290, CALCITE-7486 should be removed after upgrading Calcite to 1.42.0.
 *
 * <p>Lines 8420-8429, CALCITE-8012 should be removed after upgrading Calcite to a version that
 * includes it.
 */
public class SqlValidatorImpl implements SqlValidatorWithHints {
    // ~ Static fields/initializers ---------------------------------------------

    public static final Logger TRACER = CalciteTrace.PARSER_LOGGER;

    /** Alias generated for the source table when rewriting UPDATE to MERGE. */
    public static final String UPDATE_SRC_ALIAS = "SYS$SRC";

    /**
     * Alias generated for the target table when rewriting UPDATE to MERGE if no alias was specified
     * by the user.
     */
    public static final String UPDATE_TGT_ALIAS = "SYS$TGT";

    /** Alias prefix generated for source columns when rewriting UPDATE to MERGE. */
    public static final String UPDATE_ANON_PREFIX = "SYS$ANON";

    // ----- FLINK MODIFICATION BEGIN -----
    private static final ExtraCalciteResource EXTRA_RESOURCE =
            Resources.create(ExtraCalciteResource.class);
    // ----- FLINK MODIFICATION END -----

    // ~ Instance fields --------------------------------------------------------

    private final SqlOperatorTable opTab;
    final SqlValidatorCatalogReader catalogReader;

    /**
     * Maps {@link SqlParserPos} strings to the {@link SqlIdentifier} identifier objects at these
     * positions.
     */
    protected final Map<String, IdInfo> idPositions = new HashMap<>();

    /**
     * Maps {@link SqlNode query node} objects to the {@link SqlValidatorScope} scope created from
     * them.
     */
    protected final IdentityHashMap<SqlNode, SqlValidatorScope> scopes = new IdentityHashMap<>();

    /** Maps a {@link SqlSelect} and a {@link Clause} to the scope used by that clause. */
    private final Map<IdPair<SqlSelect, Clause>, SqlValidatorScope> clauseScopes = new HashMap<>();

    /** The name-resolution scope of a LATERAL TABLE clause. */
    private @Nullable TableScope tableScope = null;

    /**
     * Maps a {@link SqlNode node} to the {@link SqlValidatorNamespace namespace} which describes
     * what columns they contain.
     */
    protected final IdentityHashMap<SqlNode, SqlValidatorNamespace> namespaces =
            new IdentityHashMap<>();

    /**
     * Set of select expressions used as cursor definitions. In standard SQL, only the top-level
     * SELECT is a cursor; Calcite extends this with cursors as inputs to table functions.
     */
    private final Set<SqlNode> cursorSet = Sets.newIdentityHashSet();

    /**
     * Stack of objects that maintain information about function calls. A stack is needed to handle
     * nested function calls. The function call currently being validated is at the top of the
     * stack.
     */
    protected final Deque<FunctionParamInfo> functionCallStack = new ArrayDeque<>();

    private int nextGeneratedId;
    protected final RelDataTypeFactory typeFactory;
    protected final RelDataType unknownType;
    private final RelDataType booleanType;

    protected final TimeFrameSet timeFrameSet;

    /**
     * Map of derived RelDataType for each node. This is an IdentityHashMap since in some cases
     * (such as null literals) we need to discriminate by instance.
     */
    private final IdentityHashMap<SqlNode, RelDataType> nodeToTypeMap = new IdentityHashMap<>();

    /** Provides the data for {@link #getValidatedOperandTypes(SqlCall)}. */
    public final IdentityHashMap<SqlCall, List<RelDataType>> callToOperandTypesMap =
            new IdentityHashMap<>();

    private final AggFinder aggFinder;
    private final AggFinder aggOrOverFinder;
    private final AggFinder aggOrOverOrGroupFinder;
    private final AggFinder groupFinder;
    private final AggFinder overFinder;

    private Config config;

    private final Map<SqlNode, SqlNode> originalExprs = new HashMap<>();

    private @Nullable SqlNode top;

    // TODO jvs 11-Dec-2008:  make this local to performUnconditionalRewrites
    // if it's OK to expand the signature of that method.
    private boolean validatingSqlMerge;

    private boolean inWindow; // Allow nested aggregates

    private final SqlValidatorImpl.ValidationErrorFunction validationErrorFunction =
            new SqlValidatorImpl.ValidationErrorFunction();

    // TypeCoercion instance used for implicit type coercion.
    private final TypeCoercion typeCoercion;

    // ~ Constructors -----------------------------------------------------------

    /**
     * Creates a validator.
     *
     * @param opTab Operator table
     * @param catalogReader Catalog reader
     * @param typeFactory Type factory
     * @param config Config
     */
    protected SqlValidatorImpl(
            SqlOperatorTable opTab,
            SqlValidatorCatalogReader catalogReader,
            RelDataTypeFactory typeFactory,
            Config config) {
        this.opTab = requireNonNull(opTab, "opTab");
        this.catalogReader = requireNonNull(catalogReader, "catalogReader");
        this.typeFactory = requireNonNull(typeFactory, "typeFactory");
        final RelDataTypeSystem typeSystem = typeFactory.getTypeSystem();
        this.timeFrameSet =
                requireNonNull(typeSystem.deriveTimeFrameSet(TimeFrames.CORE), "timeFrameSet");
        this.config = requireNonNull(config, "config");

        // It is assumed that unknown type is nullable by default
        unknownType = typeFactory.createTypeWithNullability(typeFactory.createUnknownType(), true);
        booleanType = typeFactory.createSqlType(SqlTypeName.BOOLEAN);

        final SqlNameMatcher nameMatcher = catalogReader.nameMatcher();
        aggFinder = new AggFinder(opTab, false, true, false, null, nameMatcher);
        aggOrOverFinder = new AggFinder(opTab, true, true, false, null, nameMatcher);
        overFinder = new AggFinder(opTab, true, false, false, aggOrOverFinder, nameMatcher);
        groupFinder = new AggFinder(opTab, false, false, true, null, nameMatcher);
        aggOrOverOrGroupFinder = new AggFinder(opTab, true, true, true, null, nameMatcher);
        TypeCoercion typeCoercion = config.typeCoercionFactory().create(typeFactory, this);
        this.typeCoercion = typeCoercion;

        if (config.conformance().allowLenientCoercion()) {
            final SqlTypeCoercionRule rules =
                    first(config.typeCoercionRules(), SqlTypeCoercionRule.instance());

            final ImmutableSet<SqlTypeName> arrayMapping =
                    ImmutableSet.<SqlTypeName>builder()
                            .addAll(
                                    rules.getTypeMapping()
                                            .getOrDefault(SqlTypeName.ARRAY, ImmutableSet.of()))
                            .add(SqlTypeName.VARCHAR)
                            .add(SqlTypeName.CHAR)
                            .build();

            Map<SqlTypeName, ImmutableSet<SqlTypeName>> mapping =
                    new HashMap<>(rules.getTypeMapping());
            mapping.replace(SqlTypeName.ARRAY, arrayMapping);
            SqlTypeCoercionRule rules2 = SqlTypeCoercionRule.instance(mapping);

            SqlTypeCoercionRule.THREAD_PROVIDERS.set(rules2);
        } else if (config.typeCoercionRules() != null) {
            SqlTypeCoercionRule.THREAD_PROVIDERS.set(config.typeCoercionRules());
        }
    }

    // ~ Methods ----------------------------------------------------------------

    public SqlConformance getConformance() {
        return config.conformance();
    }

    @Override
    public SqlValidatorCatalogReader getCatalogReader() {
        return catalogReader;
    }

    @Override
    public SqlOperatorTable getOperatorTable() {
        return opTab;
    }

    @Override
    public RelDataTypeFactory getTypeFactory() {
        return typeFactory;
    }

    @Override
    public RelDataType getUnknownType() {
        return unknownType;
    }

    @Override
    public TimeFrameSet getTimeFrameSet() {
        return timeFrameSet;
    }

    @Override
    public SqlNodeList expandStar(
            SqlNodeList selectList, SqlSelect select, boolean includeSystemVars) {
        final List<SqlNode> list = new ArrayList<>();
        final PairList<String, RelDataType> types = PairList.of();
        final Map<String, SqlNode> expansions = new HashMap<>();
        for (final SqlNode selectItem : selectList) {
            final RelDataType originalType = getValidatedNodeTypeIfKnown(selectItem);
            expandSelectItem(
                    selectItem,
                    select,
                    first(originalType, unknownType),
                    list,
                    catalogReader.nameMatcher().createSet(),
                    types,
                    expansions,
                    includeSystemVars);
        }
        getRawSelectScopeNonNull(select).setExpandedSelectList(list);
        return new SqlNodeList(list, SqlParserPos.ZERO);
    }

    @Override
    public void declareCursor(SqlNode query, SqlValidatorScope parentScope) {
        cursorSet.add(query);

        // add the cursor to a map that maps the cursor to its query based on
        // the position of the cursor relative to other cursors in that call
        FunctionParamInfo funcParamInfo = requireNonNull(functionCallStack.peek(), "functionCall");
        Map<Integer, SqlNode> cursorMap = funcParamInfo.cursorPosToQueryMap;
        final int cursorCount = cursorMap.size();
        cursorMap.put(cursorCount, query);

        // create a namespace associated with the result of the query
        // that is the argument to the cursor constructor; register it
        // with a scope corresponding to the cursor
        final SqlValidatorNamespace ns;
        final SqlValidatorScope cursorScope;
        if (query instanceof SqlSelect) {
            SqlSelect select = (SqlSelect) query;
            cursorScope = new SelectScope(parentScope, getEmptyScope(), select);
            clauseScopes.put(IdPair.of(select, Clause.CURSOR), cursorScope);
            ns = createSelectNamespace(select, select);
        } else {
            final SqlCall call = (SqlCall) query;
            cursorScope =
                    new ListScope(parentScope) {
                        @Override
                        public SqlNode getNode() {
                            return call;
                        }
                    };
            if (query.isA(SqlKind.SET_QUERY)) {
                ns = createSetopNamespace(call, call);
            } else if (query.getKind() == SqlKind.VALUES) {
                ns = new TableConstructorNamespace(this, call, cursorScope, call);
            } else if (query.getKind() == SqlKind.WITH) {
                ns = new WithNamespace(this, (SqlWith) call, call);
            } else if (query.isA(SqlKind.PIPE_QUERY)) {
                // Should be registered already by registerSubQueries, along with
                // the surrogates of its operators.
                ns = getNamespaceOrThrow(query);
            } else {
                throw Util.unexpected(query.getKind());
            }
        }
        final String alias = SqlValidatorUtil.alias(query, nextGeneratedId++);
        registerNamespace(cursorScope, alias, ns, false);
    }

    @Override
    public void pushFunctionCall() {
        FunctionParamInfo funcInfo = new FunctionParamInfo();
        functionCallStack.push(funcInfo);
    }

    @Override
    public void popFunctionCall() {
        functionCallStack.pop();
    }

    @Override
    public @Nullable String getParentCursor(String columnListParamName) {
        FunctionParamInfo funcParamInfo = requireNonNull(functionCallStack.peek(), "functionCall");
        Map<String, String> parentCursorMap = funcParamInfo.columnListParamToParentCursorMap;
        return parentCursorMap.get(columnListParamName);
    }

    /**
     * If <code>selectItem</code> is "*" or "TABLE.*", expands it and returns true; otherwise writes
     * the unexpanded item.
     *
     * @param selectItem Select-list item
     * @param select Containing select clause
     * @param selectItems List that expanded items are written to
     * @param aliases Set of aliases
     * @param fields List of field names and types, in alias order
     * @param expansions Maps simple identifiers defined in the current SELECT statement to their
     *     expansions (used only when {@link SqlConformance#isSelectAlias()} requires it).
     * @param includeSystemVars If true include system vars in lists
     * @return Whether the node was expanded
     */
    private boolean expandSelectItem(
            final SqlNode selectItem,
            SqlSelect select,
            RelDataType targetType,
            List<SqlNode> selectItems,
            Set<String> aliases,
            PairList<String, RelDataType> fields,
            Map<String, SqlNode> expansions,
            boolean includeSystemVars) {
        final SqlValidatorScope selectScope;
        SqlNode expanded;
        if (SqlValidatorUtil.isMeasure(selectItem)) {
            selectScope = getMeasureScope(select);
            expanded = selectItem;
        } else {
            final SelectScope scope = (SelectScope) getWhereScope(select);
            if (expandStar(
                    selectItems, aliases, fields, includeSystemVars, scope, selectItem, false)) {
                return true;
            }

            // Expand the select item: fully-qualify columns, and convert
            // parentheses-free functions such as LOCALTIME into explicit function
            // calls.
            selectScope = getSelectScope(select);
            expanded = expandSelectExpr(selectItem, scope, select, expansions);

            // Non-strict GROUP BY or BY clause: wrap non-aggregated, non-grouped columns in
            // ANY_VALUE()
            if (isAggregate(select)
                    && (config.conformance().isNonStrictGroupBy() || select.hasByClause())
                    && isNonAggregatedNonGroupedColumn(expanded, select)) {
                expanded =
                        SqlStdOperatorTable.ANY_VALUE.createCall(
                                expanded.getParserPosition(), expanded);
            }
        }
        final String alias = SqlValidatorUtil.alias(selectItem, aliases.size());

        // If expansion has altered the natural alias, supply an explicit 'AS'.
        if (expanded != selectItem) {
            String newAlias = SqlValidatorUtil.alias(expanded, aliases.size());
            if (!Objects.equals(newAlias, alias)) {
                expanded =
                        SqlStdOperatorTable.AS.createCall(
                                selectItem.getParserPosition(),
                                expanded,
                                new SqlIdentifier(alias, SqlParserPos.ZERO));
                deriveTypeImpl(selectScope, expanded);
            }
        }

        selectItems.add(expanded);
        aliases.add(alias);

        inferUnknownTypes(targetType, selectScope, expanded);

        RelDataType type = deriveType(selectScope, expanded);
        // Re-derive SELECT ITEM's data type that may be nullable in
        // AggregatingSelectScope when it appears in advanced grouping elements such
        // as CUBE, ROLLUP, GROUPING SETS. For example, in
        //   SELECT CASE WHEN c = 1 THEN '1' ELSE '23' END AS x
        //   FROM t
        //   GROUP BY CUBE(x)
        // the 'x' should be nullable even if x's literal values are not null.
        if (selectScope instanceof AggregatingSelectScope) {
            type = requireNonNull(selectScope.nullifyType(stripAs(expanded), type));
        }
        setValidatedNodeType(expanded, type);
        fields.add(alias, type);
        return false;
    }

    /** Returns true if the node is a non-aggregated, non-grouped column in SELECT. */
    private boolean isNonAggregatedNonGroupedColumn(SqlNode node, SqlSelect select) {
        if (aggFinder.findAgg(node) != null) {
            return false;
        }

        if (node instanceof SqlIdentifier) {
            SqlNodeList groupList = select.getGroup();
            if (groupList == null) {
                return true;
            }
            return groupList.getList().stream()
                    .noneMatch(
                            groupItem ->
                                    groupItem != null && node.equalsDeep(groupItem, Litmus.IGNORE));
        }

        if (node instanceof SqlCall) {
            final SqlCall call = (SqlCall) node;
            if (call.getKind() == SqlKind.AS) {
                return isNonAggregatedNonGroupedColumn(call.operand(0), select);
            }
            return call.getOperandList().stream()
                    .anyMatch(operand -> isNonAggregatedNonGroupedColumn(operand, select));
        } else if (node instanceof SqlLiteral) {
            return true;
        }

        return false;
    }

    private static ImmutableSet<String> getFieldsAliased(final SelectScope scope) {
        final ImmutableSet.Builder<String> result = new ImmutableSet.Builder<>();

        for (SqlNode selectItem : scope.getNode().getSelectList()) {
            if (selectItem instanceof SqlCall) {
                final SqlCall call = (SqlCall) selectItem;
                if (!(call.getOperator() instanceof SqlAsOperator)
                        || !(call.operand(0) instanceof SqlIdentifier)) {
                    continue;
                }

                final SqlIdentifier fieldIdentifier = call.operand(0);
                result.add(fieldIdentifier.names.get(fieldIdentifier.names.size() - 1));
            }
        }

        return result.build();
    }

    /**
     * Returns the set of field names in the join condition specified by USING or implicitly by
     * NATURAL, de-duplicated and in order.
     */
    public @Nullable List<String> usingNames(SqlJoin join) {
        switch (join.getConditionType()) {
            case USING:
                SqlNodeList condition = (SqlNodeList) getCondition(join);
                List<String> simpleNames = SqlIdentifier.simpleNames(condition);
                return catalogReader.nameMatcher().distinctCopy(simpleNames);

            case NONE:
                if (join.isNatural()) {
                    return deriveNaturalJoinColumnList(join);
                }
                return null;

            default:
                return null;
        }
    }

    private List<String> deriveNaturalJoinColumnList(SqlJoin join) {
        return SqlValidatorUtil.deriveNaturalJoinColumnList(
                catalogReader.nameMatcher(),
                getNamespaceOrThrow(join.getLeft()).getRowType(),
                getNamespaceOrThrow(join.getRight()).getRowType());
    }

    /**
     * Expands an identifier that refers to a common column of a NATURAL or USING join into a
     * qualified reference or, for FULL JOIN, a COALESCE expression.
     */
    SqlNode expandCommonColumn(SqlSelect sqlSelect, SqlNode selectItem, SelectScope scope) {
        return expandCommonColumn(sqlSelect, selectItem, scope, true);
    }

    /**
     * As {@link #expandCommonColumn(SqlSelect, SqlNode, SelectScope)}, but allows control over
     * whether the result is wrapped with an {@code AS} operator to preserve the column alias.
     */
    SqlNode expandCommonColumn(
            SqlSelect sqlSelect, SqlNode selectItem, SelectScope scope, boolean wrapAlias) {
        if (!(selectItem instanceof SqlIdentifier)) {
            return selectItem;
        }

        final SqlNode from = sqlSelect.getFrom();
        if (!(from instanceof SqlJoin)) {
            return selectItem;
        }

        final SqlIdentifier identifier = (SqlIdentifier) selectItem;
        if (!identifier.isSimple()) {
            // Qualified identifiers (e.g. t1.col) are returned unchanged.
            // Validation of qualified common columns is performed before expansion,
            // in validateSelectCommonColumns, where the original user-written
            // identifier (with its source position) is still available.
            return selectItem;
        }

        return expandExprFromJoin((SqlJoin) from, identifier, scope, wrapAlias);
    }

    private SqlNode expandExprFromJoin(
            SqlJoin join, SqlIdentifier identifier, SelectScope scope, boolean wrapAlias) {
        final List<String> commonColumnNames;
        // NATURAL and USING (mutually exclusive, they cannot be combined) are
        // the only joins with common columns; for other joins (e.g. ON), return
        // the identifier unchanged so that regular validation reports an
        // ambiguity error where applicable.
        if (join.isNatural()) {
            commonColumnNames = deriveNaturalJoinColumnList(join);
        } else if (join.getConditionType() == JoinConditionType.USING) {
            commonColumnNames = SqlIdentifier.simpleNames((SqlNodeList) getCondition(join));
        } else {
            return identifier;
        }

        final SqlNameMatcher matcher = catalogReader.nameMatcher();
        final Set<String> fieldAliases = getFieldsAliased(scope);

        for (String name : commonColumnNames) {
            if (matcher.matches(identifier.getSimple(), name)) {
                // Take the column from each input of this join, not from every table
                // of the FROM clause; an input that is a NATURAL or USING join on the
                // column gives one column, as in 'a JOIN b USING (x) JOIN c USING (x)'
                final List<SqlNode> qualifiedNode =
                        ImmutableList.of(
                                joinInputColumn(join, true, name, identifier, scope),
                                joinInputColumn(join, false, name, identifier, scope));

                // COALESCE is only needed for FULL JOIN; for RIGHT JOIN use the right
                // column (always non-null), and for INNER/LEFT JOIN use the left column.
                final JoinType joinType = join.getJoinType();
                SqlNode colRef;
                if (joinType.generatesNullsOnLeft() && joinType.generatesNullsOnRight()) {
                    colRef =
                            SqlStdOperatorTable.COALESCE.createCall(
                                    qualifiedNode
                                            .get(0)
                                            .getParserPosition()
                                            .plus(qualifiedNode.get(1).getParserPosition()),
                                    qualifiedNode.get(0),
                                    qualifiedNode.get(1));
                } else if (joinType.generatesNullsOnLeft()) {
                    colRef = qualifiedNode.get(1);
                } else {
                    colRef = qualifiedNode.get(0);
                }

                // For joins other than FULL JOIN, the common column is represented by
                // one input column. Cast it to the common type of both inputs, as in
                // the SELECT * expansion in Permute.
                if (!joinType.generatesNullsOnLeft() || !joinType.generatesNullsOnRight()) {
                    final RelDataType leftType = deriveType(scope, qualifiedNode.get(0));
                    final RelDataType rightType = deriveType(scope, qualifiedNode.get(1));
                    final RelDataType commonType =
                            requireNonNull(
                                    SqlTypeUtil.leastRestrictiveForComparison(
                                            typeFactory, leftType, rightType),
                                    () ->
                                            "leastRestrictiveForComparison for types "
                                                    + leftType
                                                    + " and "
                                                    + rightType);
                    final RelDataType colRefType =
                            joinType.generatesNullsOnLeft() ? rightType : leftType;
                    colRef = maybeCast(colRef, colRefType, commonType);
                }

                // If there is an alias for the column, no need to wrap with an AS operator
                boolean haveAlias = fieldAliases.contains(name);
                if (haveAlias || !wrapAlias) {
                    return colRef;
                } else {
                    return SqlStdOperatorTable.AS.createCall(
                            SqlParserPos.ZERO,
                            colRef,
                            new SqlIdentifier(
                                    identifier.getSimple(), identifier.getParserPosition()));
                }
            }
        }

        // Only need to try to expand the expr from the left input of join
        // since it is always left-deep join.
        final SqlNode node = join.getLeft();
        if (node instanceof SqlJoin) {
            return expandExprFromJoin((SqlJoin) node, identifier, scope, wrapAlias);
        } else {
            return identifier;
        }
    }

    /**
     * Returns the column {@code name} of an input of a join.
     *
     * @param join Join whose left or right input has the column
     * @param left Whether to use the left input (true) or the right input (false); not the join
     *     type
     * @param name Column name
     * @param identifier Identifier being expanded, for the parser position
     * @param scope Scope of the SELECT
     */
    private SqlNode joinInputColumn(
            SqlJoin join, boolean left, String name, SqlIdentifier identifier, SelectScope scope) {
        final SqlNode input = left ? join.getLeft() : join.getRight();
        final SqlIdentifier id = new SqlIdentifier(name, identifier.getParserPosition());
        final List<ScopeChild> children;
        if (input instanceof SqlJoin) {
            // A NATURAL or USING join on the column gives one column
            final SqlNode expanded = expandExprFromJoin((SqlJoin) input, id, scope, false);
            if (expanded != id) {
                return expanded;
            }
            children = ((ListScope) getJoinScope(input)).children;
        } else {
            // The tables of the left input come first in the join's scope
            final List<ScopeChild> joinChildren = ((ListScope) getJoinScope(join)).children;
            children = ImmutableList.of(left ? joinChildren.get(0) : Util.last(joinChildren));
        }
        final SqlNameMatcher matcher = catalogReader.nameMatcher();
        for (ScopeChild child : children) {
            if (matcher.indexOf(child.namespace.getRowType().getFieldNames(), name) >= 0) {
                return new SqlIdentifier(
                        ImmutableList.of(child.name, name), identifier.getParserPosition());
            }
        }
        throw new AssertionError("column " + name + " not found in " + input);
    }

    private static void validateQualifiedCommonColumn(
            SqlJoin join, SqlIdentifier identifier, SelectScope scope, SqlValidatorImpl validator) {
        List<String> names = validator.usingNames(join);
        if (names == null) {
            // Not USING or NATURAL.
            return;
        }

        // First we should make sure that the first component is the table name.
        // Then check whether the qualified identifier contains common column.
        for (ScopeChild child : scope.children) {
            if (Objects.equals(child.name, identifier.getComponent(0).toString())) {
                if (names.contains(identifier.getComponent(1).toString())) {
                    throw validator.newValidationError(
                            identifier,
                            RESOURCE.disallowsQualifyingCommonColumn(identifier.toString()));
                }
            }
        }

        // Only need to try to validate the expr from the left input of join
        // since it is always left-deep join.
        final SqlNode node = join.getLeft();
        if (node instanceof SqlJoin) {
            validateQualifiedCommonColumn((SqlJoin) node, identifier, scope, validator);
        }
    }

    /**
     * Validates that a SQL node tree does not contain qualified references to common columns in a
     * JOIN USING or NATURAL JOIN context. This is called before identifier expansion to catch
     * user-written qualified common columns in conformances where they are disallowed (e.g. Oracle,
     * Presto).
     *
     * @param nodeList The list of SQL nodes to check
     * @param join The JOIN node containing USING/NATURAL condition
     * @param scope The select scope for resolving identifiers
     */
    private void validateNoQualifiedCommonColumns(
            SqlNodeList nodeList, SqlJoin join, SelectScope scope) {
        for (SqlNode item : nodeList) {
            item.accept(
                    new SqlShuttle() {
                        @Override
                        public SqlNode visit(SqlIdentifier id) {
                            if (!id.isSimple()) {
                                validateQualifiedCommonColumn(
                                        join, id, scope, SqlValidatorImpl.this);
                            }
                            return id;
                        }
                    });
        }
    }

    private boolean expandStar(
            List<SqlNode> selectItems,
            Set<String> aliases,
            PairList<String, RelDataType> fields,
            boolean includeSystemVars,
            SelectScope scope,
            SqlNode node,
            boolean inRowContext) {
        final SqlIdentifier identifier;
        final SqlNodeList excludeList;
        final SqlNodeList replaceList;
        if (node instanceof SqlStarExclude) {
            final SqlStarExclude starExclude = (SqlStarExclude) node;
            identifier = starExclude.getStarIdentifier();
            excludeList = starExclude.getExcludeList();
            replaceList = null;
        } else if (node instanceof SqlStarReplace) {
            final SqlStarReplace starReplace = (SqlStarReplace) node;
            identifier = starReplace.getStarIdentifier();
            excludeList = null;
            replaceList = starReplace.getReplaceList();
        } else if (node instanceof SqlIdentifier) {
            identifier = (SqlIdentifier) node;
            excludeList = null;
            replaceList = null;
        } else {
            return false;
        }
        if (!identifier.isStar()) {
            return false;
        }
        final List<SqlIdentifier> excludeIdentifiers =
                excludeList == null
                        ? Collections.emptyList()
                        : extractExcludeIdentifiers(excludeList);
        final boolean[] excludeMatched = new boolean[excludeIdentifiers.size()];
        final SqlNameMatcher nameMatcher = scope.validator.catalogReader.nameMatcher();
        if (replaceList != null) {
            final Set<String> replaceSeen = new HashSet<>();
            for (SqlNode replaceNode : replaceList) {
                final SqlCall call = (SqlCall) replaceNode;
                final SqlIdentifier aliasId = (SqlIdentifier) call.operand(1);
                final String aliasName =
                        aliasId.isSimple()
                                ? aliasId.getSimple()
                                : aliasId.names.get(aliasId.names.size() - 1);
                if (!replaceSeen.add(aliasName.toUpperCase(Locale.ROOT))) {
                    throw newValidationError(
                            aliasId,
                            RESOURCE.selectStarReplaceListContainsDuplicateColumns(aliasName));
                }
                if (!aliasId.isSimple()) {
                    final int starPrefixSize = identifier.names.size() - 1;
                    final int aliasPrefixSize = aliasId.names.size() - 1;
                    if (aliasPrefixSize != starPrefixSize) {
                        throw newValidationError(
                                aliasId,
                                RESOURCE.selectStarReplaceListContainsUnknownColumns(aliasName));
                    }
                    for (int i = 0; i < starPrefixSize; i++) {
                        if (!nameMatcher.matches(identifier.names.get(i), aliasId.names.get(i))) {
                            throw newValidationError(
                                    aliasId,
                                    RESOURCE.selectStarReplaceListContainsUnknownColumns(
                                            aliasName));
                        }
                    }
                }
            }
        }
        final Map<String, SqlNode> replaceMap = extractReplaceMap(replaceList);
        final boolean[] replaceMatched =
                replaceMap.isEmpty() ? new boolean[0] : new boolean[replaceMap.size()];
        final int originalSize = selectItems.size();
        final SqlParserPos startPosition = identifier.getParserPosition();
        final int fieldsBeforeStar = fields.size();
        switch (identifier.names.size()) {
            case 1:
                SqlNode from = scope.getNode().getFrom();
                if (from == null) {
                    throw newValidationError(identifier, RESOURCE.selectStarRequiresFrom());
                }

                boolean hasDynamicStruct = false;
                for (ScopeChild child : scope.children) {
                    final int before = fields.size();
                    if (child.namespace.getRowType().isDynamicStruct()) {
                        hasDynamicStruct = true;
                        // don't expand star if the underneath table is dynamic.
                        // Treat this star as a special field in validation/conversion and
                        // wait until execution time to expand this star.
                        final SqlNode exp =
                                new SqlIdentifier(
                                        ImmutableList.of(
                                                child.name, DynamicRecordType.DYNAMIC_STAR_PREFIX),
                                        startPosition);
                        addToSelectList(
                                selectItems, aliases, fields, exp, scope, includeSystemVars);
                    } else {
                        final SqlNode from2 = SqlNonNullableAccessors.getNode(child);
                        final SqlValidatorNamespace fromNs = getNamespaceOrThrow(from2, scope);
                        final RelDataType rowType = fromNs.getRowType();
                        for (RelDataTypeField field : rowType.getFieldList()) {
                            String columnName = field.getName();

                            // TODO: do real implicit collation here
                            final SqlIdentifier exp =
                                    new SqlIdentifier(
                                            ImmutableList.of(child.name, columnName),
                                            startPosition);
                            recordExcludeMatches(
                                    excludeIdentifiers, exp, nameMatcher, excludeMatched);
                            if (shouldExcludeField(excludeList, exp, nameMatcher)) {
                                continue;
                            }
                            final SqlNode replacement =
                                    findReplacement(columnName, replaceMap, nameMatcher);
                            if (replacement != null) {
                                recordReplaceMatch(
                                        columnName, replaceMap, nameMatcher, replaceMatched);
                                final SqlNode aliasedReplacement =
                                        SqlStdOperatorTable.AS.createCall(
                                                SqlParserPos.sum(
                                                        ImmutableList.of(
                                                                replacement.getParserPosition(),
                                                                exp.getParserPosition())),
                                                replacement,
                                                new SqlIdentifier(
                                                        columnName, exp.getParserPosition()));
                                addToSelectList(
                                        selectItems,
                                        aliases,
                                        fields,
                                        aliasedReplacement,
                                        scope,
                                        includeSystemVars);
                                continue;
                            }
                            // Don't add expanded rolled up columns
                            if (!isRolledUpColumn(exp, scope)) {
                                addOrExpandField(
                                        selectItems,
                                        aliases,
                                        fields,
                                        includeSystemVars,
                                        scope,
                                        exp,
                                        field);
                            }
                        }
                    }
                    if (child.nullable) {
                        for (int i = before; i < fields.size(); i++) {
                            final Map.Entry<String, RelDataType> entry = fields.get(i);
                            final RelDataType type = entry.getValue();
                            if (!type.isNullable()) {
                                fields.set(
                                        i,
                                        entry.getKey(),
                                        typeFactory.createTypeWithNullability(type, true));
                            }
                        }
                    }
                }
                // If NATURAL JOIN or USING is present, move key fields to the front of
                // the list, per standard SQL. Disabled if there are dynamic fields.
                if (!hasDynamicStruct || Bug.CALCITE_2400_FIXED) {
                    // If some fields before star identifier,
                    // we should move offset.
                    int offset = Math.min(calculatePermuteOffset(selectItems), originalSize);
                    new Permute(from, offset).permute(selectItems, fields);
                }
                throwIfUnknownExcludeColumns(excludeIdentifiers, excludeMatched, inRowContext);
                throwIfExcludeEliminatesAllColumns(
                        excludeIdentifiers, fieldsBeforeStar, fields, identifier, inRowContext);
                throwIfUnknownReplaceColumns(replaceMap, replaceMatched);
                return true;

            default:
                final SqlIdentifier prefixId = identifier.skipLast(1);
                final SqlValidatorScope.ResolvedImpl resolved =
                        new SqlValidatorScope.ResolvedImpl();
                final SqlNameMatcher resolvedNameMatcher =
                        scope.validator.catalogReader.nameMatcher();
                scope.resolve(prefixId.names, resolvedNameMatcher, true, resolved);
                if (resolved.count() == 0) {
                    // e.g. "select s.t.* from e"
                    // or "select r.* from e"
                    throw newValidationError(
                            prefixId, RESOURCE.unknownIdentifier(prefixId.toString()));
                }
                final RelDataType rowType = resolved.only().rowType();
                if (rowType.isDynamicStruct()) {
                    // don't expand star if the underneath table is dynamic.
                    addToSelectList(
                            selectItems,
                            aliases,
                            fields,
                            prefixId.plus(DynamicRecordType.DYNAMIC_STAR_PREFIX, startPosition),
                            scope,
                            includeSystemVars);
                } else if (rowType.isStruct()) {
                    for (RelDataTypeField field : rowType.getFieldList()) {
                        String columnName = field.getName();

                        final SqlIdentifier columnId = prefixId.plus(columnName, startPosition);
                        recordExcludeMatches(
                                excludeIdentifiers, columnId, resolvedNameMatcher, excludeMatched);
                        if (shouldExcludeField(excludeList, columnId, resolvedNameMatcher)) {
                            continue;
                        }
                        final SqlNode replacement =
                                findReplacement(columnName, replaceMap, resolvedNameMatcher);
                        if (replacement != null) {
                            recordReplaceMatch(
                                    columnName, replaceMap, resolvedNameMatcher, replaceMatched);
                            final SqlNode aliasedReplacement =
                                    SqlStdOperatorTable.AS.createCall(
                                            SqlParserPos.sum(
                                                    ImmutableList.of(
                                                            replacement.getParserPosition(),
                                                            columnId.getParserPosition())),
                                            replacement,
                                            new SqlIdentifier(
                                                    columnName, columnId.getParserPosition()));
                            addToSelectList(
                                    selectItems,
                                    aliases,
                                    fields,
                                    aliasedReplacement,
                                    scope,
                                    includeSystemVars);
                            continue;
                        }
                        // No replacement for this column; keep the original field.
                        // If the REPLACE list contains unknown columns, they will be
                        // reported by throwIfUnknownReplaceColumns after the loop.
                        // TODO: do real implicit collation here
                        addOrExpandField(
                                selectItems,
                                aliases,
                                fields,
                                includeSystemVars,
                                scope,
                                columnId,
                                field);
                    }
                } else {
                    throw newValidationError(prefixId, RESOURCE.starRequiresRecordType());
                }
                throwIfUnknownExcludeColumns(excludeIdentifiers, excludeMatched, inRowContext);
                throwIfExcludeEliminatesAllColumns(
                        excludeIdentifiers, fieldsBeforeStar, fields, identifier, inRowContext);
                throwIfUnknownReplaceColumns(replaceMap, replaceMatched);
                return true;
        }
    }

    private static int calculatePermuteOffset(List<SqlNode> selectItems) {
        for (int i = 0; i < selectItems.size(); i++) {
            SqlNode selectItem = selectItems.get(i);
            SqlNode col = stripAs(selectItem);
            if (col.getKind() == SqlKind.IDENTIFIER && selectItem.getKind() != SqlKind.AS) {
                return i;
            }
        }
        return 0;
    }

    private static boolean matchesExcludeNames(
            List<String> identifierNames,
            List<String> excludedIdentifierNames,
            SqlNameMatcher nameMatcher) {
        if (excludedIdentifierNames.size() > identifierNames.size()) {
            return false;
        }
        final int offset = identifierNames.size() - excludedIdentifierNames.size();
        for (int i = 0; i < excludedIdentifierNames.size(); i++) {
            if (!nameMatcher.matches(
                    identifierNames.get(offset + i), excludedIdentifierNames.get(i))) {
                return false;
            }
        }
        return true;
    }

    private static boolean shouldExcludeField(
            @Nullable SqlNodeList excludeList, SqlIdentifier columnId, SqlNameMatcher nameMatcher) {
        if (excludeList == null) {
            return false;
        }
        for (SqlNode node : excludeList) {
            assert node instanceof SqlIdentifier;
            if (matchesExcludeIdentifier(columnId, (SqlIdentifier) node, nameMatcher)) {
                return true;
            }
        }
        return false;
    }

    private static boolean matchesExcludeIdentifier(
            SqlIdentifier columnId, SqlIdentifier excludeIdentifier, SqlNameMatcher nameMatcher) {
        return matchesExcludeNames(columnId.names, excludeIdentifier.names, nameMatcher);
    }

    private static List<SqlIdentifier> extractExcludeIdentifiers(
            @Nullable SqlNodeList excludeList) {
        if (excludeList == null) {
            return ImmutableList.of();
        }
        final ImmutableList.Builder<SqlIdentifier> builder = ImmutableList.builder();
        for (SqlNode node : excludeList) {
            if (node instanceof SqlIdentifier) {
                builder.add((SqlIdentifier) node);
            }
        }
        return builder.build();
    }

    private static void recordExcludeMatches(
            List<SqlIdentifier> excludeIdentifiers,
            SqlIdentifier columnId,
            SqlNameMatcher nameMatcher,
            boolean[] matched) {
        for (int i = 0; i < excludeIdentifiers.size(); i++) {
            if (!matched[i]
                    && matchesExcludeIdentifier(columnId, excludeIdentifiers.get(i), nameMatcher)) {
                matched[i] = true;
            }
        }
    }

    private void throwIfUnknownExcludeColumns(
            List<SqlIdentifier> excludeIdentifiers,
            boolean[] excludeMatched,
            boolean inRowContext) {
        if (excludeIdentifiers.isEmpty()) {
            return;
        }
        final List<String> unknownExcludeNames = new ArrayList<>();
        int firstUnknownIndex = -1;
        for (int i = 0; i < excludeIdentifiers.size(); i++) {
            if (!excludeMatched[i]) {
                if (firstUnknownIndex < 0) {
                    firstUnknownIndex = i;
                }
                unknownExcludeNames.add(excludeIdentifiers.get(i).toString());
            }
        }
        if (firstUnknownIndex >= 0) {
            final String columns = String.join(", ", unknownExcludeNames);
            throw newValidationError(
                    excludeIdentifiers.get(firstUnknownIndex),
                    inRowContext
                            ? RESOURCE.rowStarExcludeListContainsUnknownColumns(columns)
                            : RESOURCE.selectStarExcludeListContainsUnknownColumns(columns));
        }
    }

    private void throwIfExcludeEliminatesAllColumns(
            List<SqlIdentifier> excludeIdentifiers,
            int fieldsBeforeStar,
            PairList<String, RelDataType> fields,
            SqlIdentifier identifier,
            boolean inRowContext) {
        if (!excludeIdentifiers.isEmpty() && fields.size() == fieldsBeforeStar) {
            throw newValidationError(
                    identifier,
                    inRowContext
                            ? RESOURCE.rowStarExcludeCannotExcludeAllColumns()
                            : RESOURCE.selectStarExcludeCannotExcludeAllColumns());
        }
    }

    private static Map<String, SqlNode> extractReplaceMap(@Nullable SqlNodeList replaceList) {
        if (replaceList == null) {
            return ImmutableMap.of();
        }
        final ImmutableMap.Builder<String, SqlNode> builder = ImmutableMap.builder();
        for (SqlNode node : replaceList) {
            assert node instanceof SqlCall;
            final SqlCall call = (SqlCall) node;
            assert call.getOperator() == SqlStdOperatorTable.AS && call.operandCount() == 2;
            final SqlNode nameNode = call.operand(1);
            assert nameNode instanceof SqlIdentifier;
            final SqlIdentifier nameId = (SqlIdentifier) nameNode;
            builder.put(
                    nameId.isSimple()
                            ? nameId.getSimple()
                            : nameId.names.get(nameId.names.size() - 1),
                    call);
        }
        return builder.build();
    }

    private static @Nullable SqlNode findReplacement(
            String columnName, Map<String, SqlNode> replaceMap, SqlNameMatcher nameMatcher) {
        for (Map.Entry<String, SqlNode> entry : replaceMap.entrySet()) {
            if (nameMatcher.matches(entry.getKey(), columnName)) {
                final SqlNode value = entry.getValue();
                return value instanceof SqlCall ? ((SqlCall) value).operand(0) : value;
            }
        }
        return null;
    }

    private static void recordReplaceMatch(
            String columnName,
            Map<String, SqlNode> replaceMap,
            SqlNameMatcher nameMatcher,
            boolean[] matched) {
        int i = 0;
        for (Map.Entry<String, SqlNode> entry : replaceMap.entrySet()) {
            if (!matched[i] && nameMatcher.matches(entry.getKey(), columnName)) {
                matched[i] = true;
            }
            i++;
        }
    }

    private void throwIfUnknownReplaceColumns(
            Map<String, SqlNode> replaceMap, boolean[] replaceMatched) {
        if (replaceMap.isEmpty()) {
            return;
        }
        final List<String> unknownReplaceNames = new ArrayList<>();
        int firstUnknownIndex = -1;
        int i = 0;
        for (Map.Entry<String, SqlNode> entry : replaceMap.entrySet()) {
            if (!replaceMatched[i]) {
                if (firstUnknownIndex < 0) {
                    firstUnknownIndex = i;
                }
                unknownReplaceNames.add(entry.getKey());
            }
            i++;
        }
        if (firstUnknownIndex >= 0) {
            final SqlNode firstUnknownExpr = Iterables.get(replaceMap.values(), firstUnknownIndex);
            final SqlNode errorNode =
                    firstUnknownExpr instanceof SqlCall
                            ? ((SqlCall) firstUnknownExpr).operand(1)
                            : firstUnknownExpr;
            throw newValidationError(
                    errorNode,
                    RESOURCE.selectStarReplaceListContainsUnknownColumns(
                            String.join(", ", unknownReplaceNames)));
        }
    }

    protected SqlNode maybeCast(SqlNode node, RelDataType currentType, RelDataType desiredType) {
        return SqlTypeUtil.equalSansNullability(typeFactory, currentType, desiredType)
                ? node
                : SqlStdOperatorTable.CAST.createCall(
                        SqlParserPos.ZERO, node, SqlTypeUtil.convertTypeToSpec(desiredType));
    }

    private boolean addOrExpandField(
            List<SqlNode> selectItems,
            Set<String> aliases,
            PairList<String, RelDataType> fields,
            boolean includeSystemVars,
            SelectScope scope,
            SqlIdentifier id,
            RelDataTypeField field) {
        switch (field.getType().getStructKind()) {
            case PEEK_FIELDS:
            case PEEK_FIELDS_DEFAULT:
                final SqlNode starExp = id.plusStar();
                expandStar(selectItems, aliases, fields, includeSystemVars, scope, starExp, false);
                return true;
            default:
                addToSelectList(selectItems, aliases, fields, id, scope, includeSystemVars);
        }

        return false;
    }

    @Override
    public SqlNode validate(SqlNode topNode) {
        SqlValidatorScope scope = new EmptyScope(this);
        scope = new CatalogScope(scope, ImmutableList.of("CATALOG"));
        final SqlNode topNode2 = validateScopedExpression(topNode, scope);
        final RelDataType type = getValidatedNodeType(topNode2);
        if (topNode2 != topNode) {
            // The top node was rewritten (for example "TABLE t" becomes
            // "SELECT * FROM t"). Callers such as Prepare still hold the original
            // node and ask for its type, so register the type for it as well.
            setValidatedNodeType(topNode, type);
        }
        return topNode2;
    }

    @Override
    public List<SqlMoniker> lookupHints(SqlNode topNode, SqlParserPos pos) {
        SqlValidatorScope scope = new EmptyScope(this);
        SqlNode outermostNode = performUnconditionalRewrites(topNode, false);
        cursorSet.add(outermostNode);
        if (outermostNode.isA(SqlKind.TOP_LEVEL)) {
            registerQuery(scope, null, outermostNode, outermostNode, null, false);
        }
        final SqlValidatorNamespace ns = getNamespace(outermostNode);
        if (ns == null) {
            throw new AssertionError("Not a query: " + outermostNode);
        }
        Collection<SqlMoniker> hintList = Sets.newTreeSet(SqlMoniker.COMPARATOR);
        lookupSelectHints(ns, pos, hintList);
        return ImmutableList.copyOf(hintList);
    }

    @Override
    public @Nullable SqlMoniker lookupQualifiedName(SqlNode topNode, SqlParserPos pos) {
        final String posString = pos.toString();
        IdInfo info = idPositions.get(posString);
        if (info != null) {
            final SqlQualified qualified = info.scope.fullyQualify(info.id);
            return new SqlIdentifierMoniker(qualified.identifier);
        } else {
            return null;
        }
    }

    /**
     * Looks up completion hints for a syntactically correct select SQL that has been parsed into an
     * expression tree.
     *
     * @param select the Select node of the parsed expression tree
     * @param pos indicates the position in the sql statement we want to get completion hints for
     * @param hintList list of {@link SqlMoniker} (sql identifiers) that can fill in at the
     *     indicated position
     */
    void lookupSelectHints(SqlSelect select, SqlParserPos pos, Collection<SqlMoniker> hintList) {
        IdInfo info = idPositions.get(pos.toString());
        if (info == null) {
            SqlNode fromNode = select.getFrom();
            final SqlValidatorScope fromScope = getFromScope(select);
            lookupFromHints(fromNode, fromScope, pos, hintList);
        } else {
            lookupNameCompletionHints(
                    info.scope, info.id.names, info.id.getParserPosition(), hintList);
        }
    }

    private void lookupSelectHints(
            SqlValidatorNamespace ns, SqlParserPos pos, Collection<SqlMoniker> hintList) {
        final SqlNode node = ns.getNode();
        if (node instanceof SqlSelect) {
            lookupSelectHints((SqlSelect) node, pos, hintList);
        }
    }

    private void lookupFromHints(
            @Nullable SqlNode node,
            SqlValidatorScope scope,
            SqlParserPos pos,
            Collection<SqlMoniker> hintList) {
        if (node == null) {
            // This can happen in cases like "select * _suggest_", so from clause is absent
            return;
        }
        final SqlValidatorNamespace ns = getNamespaceOrThrow(node);
        if (ns.isWrapperFor(IdentifierNamespace.class)) {
            IdentifierNamespace idNs = requireNonNull(ns.unwrap(IdentifierNamespace.class), "idNs");
            final SqlIdentifier id = idNs.getId();
            for (int i = 0; i < id.names.size(); i++) {
                if (pos.toString().equals(id.getComponent(i).getParserPosition().toString())) {
                    final List<SqlMoniker> objNames = new ArrayList<>();
                    SqlValidatorUtil.getSchemaObjectMonikers(
                            getCatalogReader(), id.names.subList(0, i + 1), objNames);
                    for (SqlMoniker objName : objNames) {
                        if (objName.getType() != SqlMonikerType.FUNCTION) {
                            hintList.add(objName);
                        }
                    }
                    return;
                }
            }
        }
        switch (node.getKind()) {
            case JOIN:
                lookupJoinHints((SqlJoin) node, scope, pos, hintList);
                break;
            default:
                lookupSelectHints(ns, pos, hintList);
                break;
        }
    }

    private void lookupJoinHints(
            SqlJoin join,
            SqlValidatorScope scope,
            SqlParserPos pos,
            Collection<SqlMoniker> hintList) {
        SqlNode left = join.getLeft();
        SqlNode right = join.getRight();
        SqlNode condition = join.getCondition();
        lookupFromHints(left, scope, pos, hintList);
        if (!hintList.isEmpty()) {
            return;
        }
        lookupFromHints(right, scope, pos, hintList);
        if (!hintList.isEmpty()) {
            return;
        }
        final JoinConditionType conditionType = join.getConditionType();
        switch (conditionType) {
            case ON:
                requireNonNull(condition, () -> "join.getCondition() for " + join)
                        .findValidOptions(this, getScopeOrThrow(join), pos, hintList);
                return;
            default:

                // No suggestions.
                // Not supporting hints for other types such as 'Using' yet.
        }
    }

    /**
     * Populates a list of all the valid alternatives for an identifier.
     *
     * @param scope Validation scope
     * @param names Components of the identifier
     * @param pos position
     * @param hintList a list of valid options
     */
    public final void lookupNameCompletionHints(
            SqlValidatorScope scope,
            List<String> names,
            SqlParserPos pos,
            Collection<SqlMoniker> hintList) {
        // Remove the last part of name - it is a dummy
        List<String> subNames = Util.skipLast(names);

        if (!subNames.isEmpty()) {
            // If there's a prefix, resolve it to a namespace.
            SqlValidatorNamespace ns = null;
            for (String name : subNames) {
                if (ns == null) {
                    final SqlValidatorScope.ResolvedImpl resolved =
                            new SqlValidatorScope.ResolvedImpl();
                    final SqlNameMatcher nameMatcher = catalogReader.nameMatcher();
                    scope.resolve(ImmutableList.of(name), nameMatcher, false, resolved);
                    if (resolved.count() == 1) {
                        ns = resolved.only().namespace;
                    }
                } else {
                    ns = ns.lookupChild(name);
                }
                if (ns == null) {
                    break;
                }
            }
            if (ns != null) {
                RelDataType rowType = ns.getRowType();
                if (rowType.isStruct()) {
                    for (RelDataTypeField field : rowType.getFieldList()) {
                        hintList.add(new SqlMonikerImpl(field.getName(), SqlMonikerType.COLUMN));
                    }
                }
            }

            // builtin function names are valid completion hints when the
            // identifier has only 1 name part
            findAllValidFunctionNames(names, this, hintList, pos);
        } else {
            // No prefix; use the children of the current scope (that is,
            // the aliases in the FROM clause)
            scope.findAliases(hintList);

            // If there's only one alias, add all child columns
            SelectScope selectScope = SqlValidatorUtil.getEnclosingSelectScope(scope);
            if ((selectScope != null) && (selectScope.getChildren().size() == 1)) {
                RelDataType rowType = selectScope.getChildren().get(0).getRowType();
                for (RelDataTypeField field : rowType.getFieldList()) {
                    hintList.add(new SqlMonikerImpl(field.getName(), SqlMonikerType.COLUMN));
                }
            }
        }

        findAllValidUdfNames(names, this, hintList);
    }

    private static void findAllValidUdfNames(
            List<String> names, SqlValidator validator, Collection<SqlMoniker> result) {
        final List<SqlMoniker> objNames = new ArrayList<>();
        SqlValidatorUtil.getSchemaObjectMonikers(validator.getCatalogReader(), names, objNames);
        for (SqlMoniker objName : objNames) {
            if (objName.getType() == SqlMonikerType.FUNCTION) {
                result.add(objName);
            }
        }
    }

    private static void findAllValidFunctionNames(
            List<String> names,
            SqlValidator validator,
            Collection<SqlMoniker> result,
            SqlParserPos pos) {
        // a function name can only be 1 part
        if (names.size() > 1) {
            return;
        }
        for (SqlOperator op : validator.getOperatorTable().getOperatorList()) {
            SqlIdentifier curOpId = new SqlIdentifier(op.getName(), pos);

            final SqlCall call = validator.makeNullaryCall(curOpId);
            if (call != null) {
                result.add(new SqlMonikerImpl(op.getName(), SqlMonikerType.FUNCTION));
            } else {
                if ((op.getSyntax() == SqlSyntax.FUNCTION)
                        || (op.getSyntax() == SqlSyntax.PREFIX)) {
                    if (op.getOperandTypeChecker() != null) {
                        String sig = op.getAllowedSignatures();
                        sig = sig.replace("'", "");
                        result.add(new SqlMonikerImpl(sig, SqlMonikerType.FUNCTION));
                        continue;
                    }
                    result.add(new SqlMonikerImpl(op.getName(), SqlMonikerType.FUNCTION));
                }
            }
        }
    }

    @Override
    public SqlNode validateParameterizedExpression(
            SqlNode topNode, final Map<String, RelDataType> nameToTypeMap) {
        SqlValidatorScope scope = new ParameterScope(this, nameToTypeMap);
        return validateScopedExpression(topNode, scope);
    }

    private SqlNode validateScopedExpression(SqlNode topNode, SqlValidatorScope scope) {
        SqlNode outermostNode = performUnconditionalRewrites(topNode, false);
        cursorSet.add(outermostNode);
        top = outermostNode;
        TRACER.trace("After unconditional rewrite: {}", outermostNode);
        if (outermostNode.isA(SqlKind.TOP_LEVEL)) {
            registerQuery(scope, null, outermostNode, outermostNode, null, false);
        }
        outermostNode.validate(this, scope);
        if (!outermostNode.isA(SqlKind.TOP_LEVEL)) {
            // force type derivation so that we can provide it to the
            // caller later without needing the scope
            deriveType(scope, outermostNode);
        }
        TRACER.trace("After validation: {}", outermostNode);
        return outermostNode;
    }

    @Override
    public void validateQuery(SqlNode node, SqlValidatorScope scope, RelDataType targetRowType) {
        final SqlValidatorNamespace ns = getNamespaceOrThrow(node, scope);
        if (node.getKind() == SqlKind.TABLESAMPLE) {
            List<SqlNode> operands = ((SqlCall) node).getOperandList();
            SqlSampleSpec sampleSpec = SqlLiteral.sampleValue(operands.get(1));
            if (sampleSpec instanceof SqlSampleSpec.SqlTableSampleSpec) {
                // The sampling percentage must be between 0 (0%) and 1 (100%).
                BigDecimal samplePercentage =
                        ((SqlSampleSpec.SqlTableSampleSpec) sampleSpec).sampleRate;
                // Check the samplePercentage whether is between 0 and 1
                if (samplePercentage.compareTo(BigDecimal.ZERO) < 0
                        || samplePercentage.compareTo(BigDecimal.ONE) > 0) {
                    throw SqlUtil.newContextException(
                            node.getParserPosition(), RESOURCE.invalidSampleSize());
                }
                validateFeature(RESOURCE.sQLFeature_T613(), node.getParserPosition());
            } else if (sampleSpec instanceof SqlSampleSpec.SqlSubstitutionSampleSpec) {
                validateFeature(
                        RESOURCE.sQLFeatureExt_T613_Substitution(), node.getParserPosition());
            }
        }

        validateNamespace(ns, targetRowType);
        switch (node.getKind()) {
            case EXTEND:
                // Until we have a dedicated namespace for EXTEND
                deriveType(requireNonNull(scope, "scope"), node);
                break;
            default:
                break;
        }
        if (node == top && !config.embeddedQuery()) {
            validateModality(node);
        }
        validateAccess(node, ns.getTable(), SqlAccessEnum.SELECT);

        validateSnapshot(node, scope, ns);
    }

    /**
     * Validates a namespace.
     *
     * @param namespace Namespace
     * @param targetRowType Desired row type, must not be null, may be the data type 'unknown'.
     */
    protected void validateNamespace(
            final SqlValidatorNamespace namespace, RelDataType targetRowType) {
        namespace.validate(targetRowType);
        final SqlNode node = namespace.getNode();
        if (node != null) {
            RelDataType type = namespace.getType();

            if (node == top) {
                // The top-level filter check applies only to namespaces that expose rows to the
                // caller.
                // A DML statement's target namespace does not: its must-filter fields describe how
                // the
                // table is read, not how it is written. The source query of a DML statement is
                // checked
                // separately (see validateDmlSourceFilterRequirement).
                if (!(namespace instanceof DmlNamespace)) {
                    checkFilterRequirementSatisfied(namespace, node);
                }
                if (!config.embeddedQuery()) {
                    type = SqlTypeUtil.fromMeasure(typeFactory, type);
                }
            }
            setValidatedNodeType(node, type);
        }
    }

    /**
     * Checks that {@code namespace} exposes no unsatisfied must-filter obligations, and throws
     * otherwise.
     */
    void checkFilterRequirementSatisfied(SqlValidatorNamespace namespace, SqlNode node) {
        namespace.getRowType(); // ensure the source namespace has been validated
        final FilterRequirement filterRequirement = namespace.getFilterRequirement();
        if (filterRequirement.filterFields.isEmpty()
                && filterRequirement.remnantFilterFields.isEmpty()) {
            return;
        }
        final Stream<String> mustFilterStream =
                filterRequirement.filterFields.stream()
                        .mapToObj(namespace.getRowType().getFieldNames()::get);
        final Stream<String> remnantStream =
                filterRequirement.remnantFilterFields.stream().map(q -> q.suffix().get(0));

        // Set of field names, sorted alphabetically for determinism.
        final Set<String> fieldNameSet =
                Stream.concat(mustFilterStream, remnantStream)
                        .collect(Collectors.toCollection(TreeSet::new));
        throw newValidationError(node, RESOURCE.mustFilterFieldsMissing(fieldNameSet.toString()));
    }

    @Override
    public SqlValidatorScope getEmptyScope() {
        return new EmptyScope(this);
    }

    private SqlValidatorScope getScope(SqlSelect select, Clause clause) {
        return requireNonNull(
                clauseScopes.get(IdPair.of(select, clause)),
                () -> "no " + clause + " scope for " + select);
    }

    public SqlValidatorScope getCursorScope(SqlSelect select) {
        return getScope(select, Clause.CURSOR);
    }

    @Override
    public SqlValidatorScope getWhereScope(SqlSelect select) {
        return getScope(select, Clause.WHERE);
    }

    @Override
    public SqlValidatorScope getSelectScope(SqlSelect select) {
        return getScope(select, Clause.SELECT);
    }

    @Override
    public SqlValidatorScope getMeasureScope(SqlSelect select) {
        return getScope(select, Clause.MEASURE);
    }

    @Override
    public @Nullable SelectScope getRawSelectScope(SqlSelect select) {
        SqlValidatorScope scope = clauseScopes.get(IdPair.of(select, Clause.SELECT));
        if (scope instanceof AggregatingSelectScope) {
            scope = ((AggregatingSelectScope) scope).getParent();
        }
        return (SelectScope) scope;
    }

    private SelectScope getRawSelectScopeNonNull(SqlSelect select) {
        return requireNonNull(getRawSelectScope(select), () -> "getRawSelectScope for " + select);
    }

    @Override
    public SqlValidatorScope getHavingScope(SqlSelect select) {
        // Yes, it's the same as getSelectScope
        return getScope(select, Clause.SELECT);
    }

    @Override
    public SqlValidatorScope getGroupScope(SqlSelect select) {
        // Yes, it's the same as getWhereScope
        return getScope(select, Clause.WHERE);
    }

    @Override
    public SqlValidatorScope getFromScope(SqlSelect select) {
        return requireNonNull(scopes.get(select), () -> "no scope for " + select);
    }

    @Override
    public SqlValidatorScope getOrderScope(SqlSelect select) {
        return getScope(select, Clause.ORDER);
    }

    @Override
    public SqlValidatorScope getMatchRecognizeScope(SqlMatchRecognize node) {
        return getScopeOrThrow(node);
    }

    @Override
    public SqlValidatorScope getLambdaScope(SqlLambda node) {
        return getScopeOrThrow(node);
    }

    @Override
    public SqlValidatorScope getJoinScope(SqlNode node) {
        return requireNonNull(scopes.get(stripAs(node)), () -> "scope for " + node);
    }

    @Override
    public SqlValidatorScope getOverScope(SqlNode node) {
        return getScopeOrThrow(node);
    }

    @Override
    public SqlValidatorScope getWithScope(SqlNode withItem) {
        assert withItem.getKind() == SqlKind.WITH_ITEM;
        return getScopeOrThrow(withItem);
    }

    private SqlValidatorScope getScopeOrThrow(SqlNode node) {
        return requireNonNull(scopes.get(node), () -> "scope for " + node);
    }

    private @Nullable SqlValidatorNamespace getNamespace(SqlNode node, SqlValidatorScope scope) {
        if (node instanceof SqlIdentifier && scope instanceof DelegatingScope) {
            final SqlIdentifier id = (SqlIdentifier) node;
            final DelegatingScope idScope = (DelegatingScope) ((DelegatingScope) scope).getParent();
            return getNamespace(id, idScope);
        } else if (node instanceof SqlCall) {
            // Handle extended identifiers.
            final SqlCall call = (SqlCall) node;
            switch (call.getOperator().getKind()) {
                case TABLE_REF:
                    return getNamespace(call.operand(0), scope);
                case EXTEND:
                    final SqlNode operand0 = call.getOperandList().get(0);
                    final SqlIdentifier identifier =
                            operand0.getKind() == SqlKind.TABLE_REF
                                    ? ((SqlCall) operand0).operand(0)
                                    : (SqlIdentifier) operand0;
                    final DelegatingScope idScope = (DelegatingScope) scope;
                    return getNamespace(identifier, idScope);
                case AS:
                    final SqlNode nested = call.getOperandList().get(0);
                    switch (nested.getKind()) {
                        case TABLE_REF:
                        case EXTEND:
                            return getNamespace(nested, scope);
                        default:
                            break;
                    }
                    break;
                default:
                    break;
            }
        }
        return getNamespace(node);
    }

    private @Nullable SqlValidatorNamespace getNamespace(
            SqlIdentifier id, @Nullable DelegatingScope scope) {
        if (id.isSimple()) {
            final SqlNameMatcher nameMatcher = catalogReader.nameMatcher();
            final SqlValidatorScope.ResolvedImpl resolved = new SqlValidatorScope.ResolvedImpl();
            requireNonNull(scope, () -> "scope needed to lookup " + id)
                    .resolve(id.names, nameMatcher, false, resolved);
            if (resolved.count() == 1) {
                return resolved.only().namespace;
            }
        }
        return getNamespace(id);
    }

    @Override
    public @Nullable SqlValidatorNamespace getNamespace(SqlNode node) {
        switch (node.getKind()) {
            case AS:

                // AS has a namespace if it has a column list 'AS t (c1, c2, ...)'
                final SqlValidatorNamespace ns = namespaces.get(node);
                if (ns != null) {
                    return ns;
                }
            // fall through
            case TABLE_REF:
            case LATERAL:
            case SNAPSHOT:
            case OVER:
            case COLLECTION_TABLE:
            case ORDER_BY:
            case TABLESAMPLE:
                return getNamespace(((SqlCall) node).operand(0));
            default:
                return namespaces.get(node);
        }
    }

    /**
     * Namespace for the given node.
     *
     * @param node node to compute the namespace for
     * @return namespace for the given node, never null
     * @see #getNamespace(SqlNode)
     */
    @API(since = "1.27", status = API.Status.INTERNAL)
    SqlValidatorNamespace getNamespaceOrThrow(SqlNode node) {
        return requireNonNull(getNamespace(node), () -> "namespace for " + node);
    }

    /**
     * Namespace for the given node.
     *
     * @param node node to compute the namespace for
     * @param scope namespace scope
     * @return namespace for the given node, never null
     * @see #getNamespace(SqlNode)
     */
    @API(since = "1.27", status = API.Status.INTERNAL)
    SqlValidatorNamespace getNamespaceOrThrow(SqlNode node, SqlValidatorScope scope) {
        return requireNonNull(
                getNamespace(node, scope), () -> "namespace for " + node + ", scope " + scope);
    }

    /**
     * Namespace for the given node.
     *
     * @param id identifier to resolve
     * @param scope namespace scope
     * @return namespace for the given node, never null
     * @see #getNamespace(SqlIdentifier, DelegatingScope)
     */
    @API(since = "1.26", status = API.Status.INTERNAL)
    SqlValidatorNamespace getNamespaceOrThrow(SqlIdentifier id, @Nullable DelegatingScope scope) {
        return requireNonNull(
                getNamespace(id, scope), () -> "namespace for " + id + ", scope " + scope);
    }

    private void handleOffsetFetch(@Nullable SqlNode offset, @Nullable SqlNode fetch) {
        if (offset instanceof SqlDynamicParam) {
            setValidatedNodeType(offset, typeFactory.createSqlType(SqlTypeName.DECIMAL));
        }
        if (fetch instanceof SqlDynamicParam) {
            setValidatedNodeType(fetch, typeFactory.createSqlType(SqlTypeName.DECIMAL));
        }
    }

    private void validateOffsetFetchExpression(@Nullable SqlNode node, String kind) {
        if (node == null || node instanceof SqlDynamicParam) {
            return;
        }
        if (SqlUtil.isNullLiteral(node, true)) {
            throw newValidationError(node, RESOURCE.offsetFetchExpressionEvaluatedToNull(kind));
        }
        if (node instanceof SqlNumericLiteral
                && requireNonNull(((SqlNumericLiteral) node).bigDecimalValue()).signum() < 0) {
            throw newValidationError(node, RESOURCE.offsetFetchValueMustNotBeNegative(kind));
        }
        validateNoAggs(aggOrOverFinder, node, kind);
        node.accept(
                new SqlBasicVisitor<@Nullable Void>() {
                    @Override
                    public @Nullable Void visit(SqlIdentifier id) {
                        if (makeNullaryCall(id) != null) {
                            return null;
                        }
                        throw newValidationError(
                                id,
                                RESOURCE.offsetFetchExpressionCannotReferenceColumn(
                                        kind, id.toString()));
                    }
                });
        final SqlValidatorScope scope = getEmptyScope();
        inferUnknownTypes(typeFactory.createSqlType(SqlTypeName.DECIMAL), scope, node);
        validateExpr(node, scope);
        final RelDataType type = getValidatedNodeType(node);
        if (!SqlTypeUtil.isNumeric(type)) {
            throw newValidationError(
                    node,
                    RESOURCE.offsetFetchExpressionMustBeNumeric(kind, type.getFullTypeString()));
        }
    }

    /**
     * Performs expression rewrites which are always used unconditionally. These rewrites massage
     * the expression tree into a standard form so that the rest of the validation logic can be
     * simpler.
     *
     * <p>Returns null if and only if the original expression is null.
     *
     * @param node expression to be rewritten
     * @param underFrom whether node appears directly under a FROM clause
     * @return rewritten expression, or null if the original expression is null
     */
    @Contract("!null, _ -> !null")
    protected @Nullable SqlNode performUnconditionalRewrites(
            @Nullable SqlNode node, boolean underFrom) {
        if (node == null) {
            return null;
        }

        // first transform operands and invoke generic call rewrite
        if (node instanceof SqlCall) {
            if (node instanceof SqlMerge) {
                validatingSqlMerge = true;
            }
            SqlCall call = (SqlCall) node;
            final SqlKind kind = call.getKind();
            final List<SqlNode> operands = call.getOperandList();
            for (int i = 0; i < operands.size(); i++) {
                SqlNode operand = operands.get(i);
                boolean childUnderFrom;
                if (kind == SqlKind.SELECT) {
                    childUnderFrom = i == SqlSelect.FROM_OPERAND;
                } else if (kind == SqlKind.AS && (i == 0)) {
                    // for an aliased expression, it is under FROM if
                    // the AS expression is under FROM
                    childUnderFrom = underFrom;
                } else {
                    childUnderFrom = false;
                }
                SqlNode newOperand = performUnconditionalRewrites(operand, childUnderFrom);
                if (newOperand != null && newOperand != operand) {
                    call.setOperand(i, newOperand);
                }
            }

            if (call.getOperator() instanceof SqlUnresolvedFunction) {
                assert call instanceof SqlBasicCall;
                final SqlUnresolvedFunction function = (SqlUnresolvedFunction) call.getOperator();
                // This function hasn't been resolved yet.  Perform
                // a half-hearted resolution now in case it's a
                // builtin function requiring special casing.  If it's
                // not, we'll handle it later during overload resolution.
                final List<SqlOperator> overloads = new ArrayList<>();
                opTab.lookupOperatorOverloads(
                        function.getNameAsId(),
                        function.getFunctionType(),
                        SqlSyntax.FUNCTION,
                        overloads,
                        catalogReader.nameMatcher());
                if (overloads.size() == 1) {
                    ((SqlBasicCall) call).setOperator(overloads.get(0));
                }
            }
            if (config.callRewrite()) {
                node = call.getOperator().rewriteCall(this, call);
            }
        } else if (node instanceof SqlNodeList) {
            final SqlNodeList list = (SqlNodeList) node;
            for (int i = 0; i < list.size(); i++) {
                SqlNode operand = list.get(i);
                SqlNode newOperand = performUnconditionalRewrites(operand, false);
                if (newOperand != null) {
                    list.set(i, newOperand);
                }
            }
        }

        // now transform node itself
        final SqlKind kind = node.getKind();
        switch (kind) {
            case VALUES:
                // Do not rewrite VALUES clauses.
                // At some point we used to rewrite VALUES(...) clauses
                // to (SELECT * FROM VALUES(...)) but this was problematic
                // in various cases such as FROM (VALUES(...)) [ AS alias ]
                // where the rewrite was invoked over and over making the
                // expression grow indefinitely.
                return node;
            case ORDER_BY:
                {
                    SqlOrderBy orderBy = (SqlOrderBy) node;
                    handleOffsetFetch(orderBy.offset, orderBy.fetch);
                    if (orderBy.query instanceof SqlSelect) {
                        SqlSelect select = (SqlSelect) orderBy.query;

                        // Don't clobber existing ORDER BY, OFFSET, or FETCH. ORDER BY may be
                        // needed for an order-sensitive function like RANK; OFFSET and FETCH
                        // must remain on the query where they were introduced.
                        if (select.getOrderList() == null
                                && select.getOffset() == null
                                && select.getFetch() == null) {
                            // push ORDER BY into existing select
                            select.setOrderBy(orderBy.orderList);
                            select.setOffset(orderBy.offset);
                            select.setFetch(orderBy.fetch);
                            return select;
                        }
                    }
                    if (orderBy.query instanceof SqlWith
                            && ((SqlWith) orderBy.query).body instanceof SqlSelect) {
                        SqlWith with = (SqlWith) orderBy.query;
                        SqlSelect select = (SqlSelect) with.body;

                        // Don't clobber existing ORDER BY, OFFSET, or FETCH. ORDER BY may be
                        // needed for an order-sensitive function like RANK; OFFSET and FETCH
                        // must remain on the query where they were introduced.
                        if (select.getOrderList() == null
                                && select.getOffset() == null
                                && select.getFetch() == null) {
                            // push ORDER BY into existing select
                            select.setOrderBy(orderBy.orderList);
                            select.setOffset(orderBy.offset);
                            select.setFetch(orderBy.fetch);
                            return with;
                        }
                    }
                    final SqlNodeList selectList = new SqlNodeList(SqlParserPos.ZERO);
                    selectList.add(SqlIdentifier.star(SqlParserPos.ZERO));
                    final SqlNodeList orderList;
                    SqlSelect innerSelect = getInnerSelect(node);
                    if (innerSelect != null && isAggregate(innerSelect)) {
                        orderList = SqlNode.clone(orderBy.orderList);
                        // We assume that ORDER BY item does not have ASC etc.
                        // We assume that ORDER BY item is present in SELECT list.
                        for (int i = 0; i < orderList.size(); i++) {
                            SqlNode sqlNode = orderList.get(i);
                            SqlNodeList selectList2 =
                                    SqlNonNullableAccessors.getSelectList(innerSelect);
                            for (Ord<SqlNode> sel : Ord.zip(selectList2)) {
                                if (stripAs(sel.e).equalsDeep(sqlNode, Litmus.IGNORE)) {
                                    orderList.set(
                                            i,
                                            SqlLiteral.createExactNumeric(
                                                    Integer.toString(sel.i + 1),
                                                    SqlParserPos.ZERO));
                                }
                            }
                        }
                    } else {
                        orderList = orderBy.orderList;
                    }
                    return new SqlSelect(
                            SqlParserPos.ZERO,
                            null,
                            selectList,
                            orderBy.query,
                            null,
                            null,
                            null,
                            null,
                            null,
                            orderList,
                            orderBy.offset,
                            orderBy.fetch,
                            null);
                }

            case EXPLICIT_TABLE:
                {
                    // (TABLE t) is equivalent to (SELECT * FROM t)
                    SqlCall call = (SqlCall) node;
                    final SqlNodeList selectList = new SqlNodeList(SqlParserPos.ZERO);
                    selectList.add(SqlIdentifier.star(SqlParserPos.ZERO));
                    return new SqlSelect(
                            SqlParserPos.ZERO,
                            null,
                            selectList,
                            call.operand(0),
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null);
                }

            case DELETE:
                {
                    SqlDelete call = (SqlDelete) node;
                    SqlSelect select = createSourceSelectForDelete(call);
                    call.setSourceSelect(select);
                    break;
                }

            case UPDATE:
                {
                    SqlUpdate call = (SqlUpdate) node;
                    SqlSelect select = createSourceSelectForUpdate(call);
                    call.setSourceSelect(select);

                    // See if we're supposed to rewrite UPDATE to MERGE
                    // (unless this is the UPDATE clause of a MERGE,
                    // in which case leave it alone).
                    if (!validatingSqlMerge) {
                        SqlNode selfJoinSrcExpr =
                                getSelfJoinExprForUpdate(call.getTargetTable(), UPDATE_SRC_ALIAS);
                        if (selfJoinSrcExpr != null) {
                            node = rewriteUpdateToMerge(call, selfJoinSrcExpr);
                        }
                    }
                    break;
                }

            case MERGE:
                {
                    SqlMerge call = (SqlMerge) node;
                    rewriteMerge(call);
                    break;
                }
            default:
                break;
        }
        return node;
    }

    private static @Nullable SqlSelect getInnerSelect(SqlNode node) {
        for (; ; ) {
            if (node instanceof SqlSelect) {
                return (SqlSelect) node;
            } else if (node instanceof SqlOrderBy) {
                node = ((SqlOrderBy) node).query;
            } else if (node instanceof SqlWith) {
                node = ((SqlWith) node).body;
            } else {
                return null;
            }
        }
    }

    /**
     * Shuttle that copies every call and identifier of a tree, so that the copy shares no mutable
     * node with the original.
     */
    private static class DeepCopyShuttle extends SqlShuttle {
        @Override
        public @Nullable SqlNode visit(SqlCall call) {
            final CallCopyingArgHandler argHandler = new CallCopyingArgHandler(call, true);
            call.getOperator().acceptCall(this, call, false, argHandler);
            return argHandler.result();
        }

        @Override
        public @Nullable SqlNode visit(SqlIdentifier id) {
            return id.clone(id.getParserPosition());
        }
    }

    private static void rewriteMerge(SqlMerge call) {
        SqlNodeList selectList;
        SqlUpdate updateStmt = call.getUpdateCall();
        if (updateStmt != null) {
            // if we have an update statement, just clone the select list
            // from the update statement's source since it's the same as
            // what we want for the select list of the merge source -- '*'
            // followed by the update set expressions. The list must be a deep copy:
            // a shallow clone would share sub-queries (and their identifiers) with
            // the update's own source select, and the validator keeps only one
            // scope per node, so correlated references would be resolved against
            // the wrong scope.
            SqlSelect sourceSelect = SqlNonNullableAccessors.getSourceSelect(updateStmt);
            selectList =
                    (SqlNodeList)
                            requireNonNull(
                                    SqlNonNullableAccessors.getSelectList(sourceSelect)
                                            .accept(new DeepCopyShuttle()));
        } else {
            // otherwise, just use select *
            selectList = new SqlNodeList(SqlParserPos.ZERO);
            selectList.add(SqlIdentifier.star(SqlParserPos.ZERO));
        }
        SqlNode targetTable = call.getTargetTable();
        if (call.getAlias() != null) {
            targetTable = SqlValidatorUtil.addAlias(targetTable, call.getAlias().getSimple());
        }

        // Provided there is an insert substatement, the source select for
        // the merge is a left outer join between the source in the USING
        // clause and the target table; otherwise, the join is just an
        // inner join.  Need to clone the source table reference in order
        // for validation to work
        SqlNode sourceTableRef = call.getSourceTableRef();
        SqlInsert insertCall = call.getInsertCall();
        JoinType joinType = (insertCall == null) ? JoinType.INNER : JoinType.LEFT;
        final SqlNode leftJoinTerm = SqlNode.clone(sourceTableRef);
        SqlNode outerJoin =
                new SqlJoin(
                        SqlParserPos.ZERO,
                        leftJoinTerm,
                        SqlLiteral.createBoolean(false, SqlParserPos.ZERO),
                        joinType.symbol(SqlParserPos.ZERO),
                        targetTable,
                        JoinConditionType.ON.symbol(SqlParserPos.ZERO),
                        call.getCondition());
        SqlSelect select =
                new SqlSelect(
                        SqlParserPos.ZERO,
                        null,
                        selectList,
                        outerJoin,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null);
        call.setSourceSelect(select);

        // Source for the insert call is a select of the source table
        // reference with the select list being the value expressions;
        // note that the values clause has already been converted to a
        // select on the values row constructor; so we need to extract
        // that via the from clause on the select
        if (insertCall != null) {
            SqlCall valuesCall = (SqlCall) insertCall.getSource();
            SqlCall rowCall = valuesCall.operand(0);
            selectList = new SqlNodeList(rowCall.getOperandList(), SqlParserPos.ZERO);
            final SqlNode insertSource = SqlNode.clone(sourceTableRef);
            select =
                    new SqlSelect(
                            SqlParserPos.ZERO,
                            null,
                            selectList,
                            insertSource,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null);
            insertCall.setSource(select);
        }
    }

    private SqlNode rewriteUpdateToMerge(SqlUpdate updateCall, SqlNode selfJoinSrcExpr) {
        // Make sure target has an alias.
        SqlIdentifier updateAlias = updateCall.getAlias();
        if (updateAlias == null) {
            updateAlias = new SqlIdentifier(UPDATE_TGT_ALIAS, SqlParserPos.ZERO);
            updateCall.setAlias(updateAlias);
        }
        SqlNode selfJoinTgtExpr =
                getSelfJoinExprForUpdate(updateCall.getTargetTable(), updateAlias.getSimple());
        requireNonNull(selfJoinTgtExpr, "selfJoinTgtExpr");

        // Create join condition between source and target exprs,
        // creating a conjunction with the user-level WHERE
        // clause if one was supplied
        SqlNode condition = updateCall.getCondition();
        SqlNode selfJoinCond =
                SqlStdOperatorTable.EQUALS.createCall(
                        SqlParserPos.ZERO, selfJoinSrcExpr, selfJoinTgtExpr);
        if (condition == null) {
            condition = selfJoinCond;
        } else {
            condition =
                    SqlStdOperatorTable.AND.createCall(SqlParserPos.ZERO, selfJoinCond, condition);
        }
        SqlNode target = updateCall.getTargetTable().clone(SqlParserPos.ZERO);

        // For the source, we need to anonymize the fields, so
        // that for a statement like UPDATE T SET I = I + 1,
        // there's no ambiguity for the "I" in "I + 1";
        // this is OK because the source and target have
        // identical values due to the self-join.
        // Note that we anonymize the source rather than the
        // target because downstream, the optimizer rules
        // don't want to see any projection on top of the target.
        IdentifierNamespace ns = new IdentifierNamespace(this, target, null, castNonNull(null));
        RelDataType rowType = ns.getRowType();
        SqlNode source = updateCall.getTargetTable().clone(SqlParserPos.ZERO);
        final SqlNodeList selectList = new SqlNodeList(SqlParserPos.ZERO);
        int i = 1;
        for (RelDataTypeField field : rowType.getFieldList()) {
            SqlIdentifier col = new SqlIdentifier(field.getName(), SqlParserPos.ZERO);
            selectList.add(SqlValidatorUtil.addAlias(col, UPDATE_ANON_PREFIX + i));
            ++i;
        }
        source =
                new SqlSelect(
                        SqlParserPos.ZERO,
                        null,
                        selectList,
                        source,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null);
        source = SqlValidatorUtil.addAlias(source, UPDATE_SRC_ALIAS);
        SqlMerge mergeCall =
                new SqlMerge(
                        updateCall.getParserPosition(),
                        target,
                        condition,
                        source,
                        updateCall,
                        null,
                        null,
                        updateCall.getAlias());
        rewriteMerge(mergeCall);
        return mergeCall;
    }

    /**
     * Allows a subclass to provide information about how to convert an UPDATE into a MERGE via
     * self-join. If this method returns null, then no such conversion takes place. Otherwise, this
     * method should return a suitable unique identifier expression for the given table.
     *
     * @param table identifier for table being updated
     * @param alias alias to use for qualifying columns in expression, or null for unqualified
     *     references; if this is equal to {@value #UPDATE_SRC_ALIAS}, then column references have
     *     been anonymized to "SYS$ANONx", where x is the 1-based column number.
     * @return expression for unique identifier, or null to prevent conversion
     */
    protected @Nullable SqlNode getSelfJoinExprForUpdate(SqlNode table, String alias) {
        return null;
    }

    /**
     * Creates the SELECT statement that putatively feeds rows into an UPDATE statement to be
     * updated.
     *
     * @param call Call to the UPDATE operator
     * @return select statement
     */
    protected SqlSelect createSourceSelectForUpdate(SqlUpdate call) {
        final SqlNodeList selectList = new SqlNodeList(SqlParserPos.ZERO);
        selectList.add(SqlIdentifier.star(SqlParserPos.ZERO));
        int ordinal = 0;
        for (SqlNode exp : call.getSourceExpressionList()) {
            // Force unique aliases to avoid a duplicate for Y with
            // SET X=Y
            String alias = SqlUtil.deriveAliasFromOrdinal(ordinal);
            selectList.add(SqlValidatorUtil.addAlias(exp, alias));
            ++ordinal;
        }
        SqlNode sourceTable = call.getTargetTable();
        SqlIdentifier alias = call.getAlias();
        if (alias != null) {
            sourceTable = SqlValidatorUtil.addAlias(sourceTable, alias.getSimple());
        }
        return new SqlSelect(
                SqlParserPos.ZERO,
                null,
                selectList,
                sourceTable,
                call.getCondition(),
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null);
    }

    /**
     * Creates the SELECT statement that putatively feeds rows into a DELETE statement to be
     * deleted.
     *
     * @param call Call to the DELETE operator
     * @return select statement
     */
    protected SqlSelect createSourceSelectForDelete(SqlDelete call) {
        final SqlNodeList selectList = new SqlNodeList(SqlParserPos.ZERO);
        selectList.add(SqlIdentifier.star(SqlParserPos.ZERO));
        SqlNode sourceTable = call.getTargetTable();
        SqlIdentifier alias = call.getAlias();
        if (alias != null) {
            sourceTable = SqlValidatorUtil.addAlias(sourceTable, alias.getSimple());
        }
        return new SqlSelect(
                SqlParserPos.ZERO,
                null,
                selectList,
                sourceTable,
                call.getCondition(),
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null);
    }

    /**
     * Returns null if there is no common type. E.g. if the rows have a different number of columns.
     */
    @Nullable RelDataType getTableConstructorRowType(SqlCall values, SqlValidatorScope scope) {
        final List<SqlNode> rows = values.getOperandList();
        assert !rows.isEmpty();
        final List<RelDataType> rowTypes = new ArrayList<>();
        for (final SqlNode row : rows) {
            assert row.getKind() == SqlKind.ROW;
            SqlCall rowConstructor = (SqlCall) row;

            // REVIEW jvs 10-Sept-2003: Once we support single-row queries as
            // rows, need to infer aliases from there.
            final List<String> aliasList = new ArrayList<>();
            final List<RelDataType> typeList = new ArrayList<>();
            for (Ord<SqlNode> column : Ord.zip(rowConstructor.getOperandList())) {
                final String alias = SqlValidatorUtil.alias(column.e, column.i);
                aliasList.add(alias);
                final RelDataType type = deriveType(scope, column.e);
                typeList.add(type);
            }
            rowTypes.add(typeFactory.createStructType(typeList, aliasList));
        }
        if (rows.size() == 1) {
            // TODO jvs 10-Oct-2005:  get rid of this workaround once
            // leastRestrictive can handle all cases
            return rowTypes.get(0);
        }
        return typeFactory.leastRestrictive(rowTypes);
    }

    @Override
    public RelDataType getValidatedNodeType(SqlNode node) {
        RelDataType type = getValidatedNodeTypeIfKnown(node);
        if (type == null) {
            if (node.getKind() == SqlKind.IDENTIFIER) {
                throw newValidationError(node, RESOURCE.unknownIdentifier(node.toString()));
            }
            throw Util.needToImplement(node);
        } else {
            return type;
        }
    }

    @Override
    public @Nullable RelDataType getValidatedNodeTypeIfKnown(SqlNode node) {
        final RelDataType type = nodeToTypeMap.get(node);
        if (type != null) {
            return type;
        }
        final SqlValidatorNamespace ns = getNamespace(node);
        if (ns != null) {
            return ns.getType();
        }
        final SqlNode original = originalExprs.get(node);
        if (original != null && original != node) {
            return getValidatedNodeTypeIfKnown(original);
        }
        if (node instanceof SqlIdentifier) {
            return getCatalogReader().getNamedType((SqlIdentifier) node);
        }
        return null;
    }

    @Override
    public @Nullable List<RelDataType> getValidatedOperandTypes(SqlCall call) {
        return callToOperandTypesMap.get(call);
    }

    /**
     * Saves the type of a {@link SqlNode}, now that it has been validated.
     *
     * <p>Unlike the base class method, this method is not deprecated. It is available from within
     * Calcite, but is not part of the public API.
     *
     * @param node A SQL parse tree node, never null
     * @param type Its type; must not be null
     */
    @Override
    public final void setValidatedNodeType(SqlNode node, RelDataType type) {
        requireNonNull(type, "type");
        requireNonNull(node, "node");
        if (type.equals(unknownType)) {
            // don't set anything until we know what it is, and don't overwrite
            // a known type with the unknown type
            return;
        }
        SqlValidatorUtil.validateGeographyMapKeys(this, node, type);
        nodeToTypeMap.put(node, type);
    }

    @Override
    public void removeValidatedNodeType(SqlNode node) {
        nodeToTypeMap.remove(node);
    }

    @Override
    public @Nullable SqlCall makeNullaryCall(SqlIdentifier id) {
        if (!id.isComponentQuoted(id.names.size() - 1)) {
            final List<SqlOperator> list = new ArrayList<>();
            opTab.lookupOperatorOverloads(
                    id, null, SqlSyntax.FUNCTION, list, catalogReader.nameMatcher());
            for (SqlOperator operator : list) {
                if (operator.getSyntax() == SqlSyntax.FUNCTION_ID
                        || operator.getSyntax() == SqlSyntax.FUNCTION_ID_CONSTANT) {
                    // Even though this looks like an identifier, it is a
                    // actually a call to a function. Construct a fake
                    // call to this function, so we can use the regular
                    // operator validation.
                    SqlCall sqlCall =
                            new SqlBasicCall(
                                            operator,
                                            ImmutableList.of(),
                                            id.getParserPosition(),
                                            null)
                                    .withExpanded(true);
                    if (operator.getSyntax() == SqlSyntax.FUNCTION_ID_CONSTANT
                            && !this.config
                                    .conformance()
                                    .allowNiladicConstantWithoutParentheses()) {
                        throw handleUnresolvedFunction(sqlCall, operator, ImmutableList.of(), null);
                    }
                    return sqlCall;
                }
            }
        }
        return null;
    }

    @Override
    public RelDataType deriveType(SqlValidatorScope scope, SqlNode expr) {
        requireNonNull(scope, "scope");
        requireNonNull(expr, "expr");

        // if we already know the type, no need to re-derive
        RelDataType type = nodeToTypeMap.get(expr);
        if (type != null) {
            return type;
        }
        final SqlValidatorNamespace ns = getNamespace(expr);
        if (ns != null) {
            return ns.getType();
        }
        type = deriveTypeImpl(scope, expr);
        requireNonNull(type, "SqlValidator.deriveTypeInternal returned null");
        setValidatedNodeType(expr, type);
        return type;
    }

    /** Derives the type of a node, never null. */
    RelDataType deriveTypeImpl(SqlValidatorScope scope, SqlNode operand) {
        DeriveTypeVisitor v = new DeriveTypeVisitor(scope);
        final RelDataType type = operand.accept(v);
        return requireNonNull(scope.nullifyType(operand, type));
    }

    @Override
    public RelDataType deriveConstructorType(
            SqlValidatorScope scope,
            SqlCall call,
            SqlFunction unresolvedConstructor,
            @Nullable SqlFunction resolvedConstructor,
            List<RelDataType> argTypes) {
        SqlIdentifier sqlIdentifier = unresolvedConstructor.getSqlIdentifier();
        requireNonNull(sqlIdentifier, "sqlIdentifier");
        RelDataType type = catalogReader.getNamedType(sqlIdentifier);
        if (type == null) {
            // TODO jvs 12-Feb-2005:  proper type name formatting
            throw newValidationError(
                    sqlIdentifier, RESOURCE.unknownDatatypeName(sqlIdentifier.toString()));
        }

        if (resolvedConstructor == null) {
            if (call.operandCount() > 0) {
                // This is not a default constructor invocation, and
                // no user-defined constructor could be found
                throw handleUnresolvedFunction(call, unresolvedConstructor, argTypes, null);
            }
        } else {
            SqlCall testCall =
                    resolvedConstructor.createCall(call.getParserPosition(), call.getOperandList());
            RelDataType returnType = resolvedConstructor.validateOperands(this, scope, testCall);
            assert type == returnType;
        }

        if (config.identifierExpansion()) {
            if (resolvedConstructor != null) {
                ((SqlBasicCall) call).setOperator(resolvedConstructor);
            } else {
                // fake a fully-qualified call to the default constructor
                ((SqlBasicCall) call)
                        .setOperator(
                                new SqlFunction(
                                        requireNonNull(
                                                type.getSqlIdentifier(),
                                                () -> "sqlIdentifier of " + type),
                                        ReturnTypes.explicit(type),
                                        null,
                                        null,
                                        null,
                                        SqlFunctionCategory.USER_DEFINED_CONSTRUCTOR));
            }
        }
        return type;
    }

    @Override
    public CalciteException handleUnresolvedFunction(
            SqlCall call,
            SqlOperator unresolvedFunction,
            List<RelDataType> argTypes,
            @Nullable List<String> argNames) {
        // For builtins, we can give a better error message
        final List<SqlOperator> overloads = new ArrayList<>();
        opTab.lookupOperatorOverloads(
                unresolvedFunction.getNameAsId(),
                null,
                SqlSyntax.FUNCTION,
                overloads,
                catalogReader.nameMatcher());
        if (overloads.size() == 1) {
            SqlFunction fun = (SqlFunction) overloads.get(0);
            if ((fun.getSqlIdentifier() == null)
                    && (fun.getSyntax() != SqlSyntax.FUNCTION_ID
                            && fun.getSyntax() != SqlSyntax.FUNCTION_ID_CONSTANT)) {
                final int expectedArgCount = fun.getOperandCountRange().getMin();
                throw newValidationError(
                        call,
                        RESOURCE.invalidArgCount(call.getOperator().getName(), expectedArgCount));
            }
        }

        final String signature;
        if (unresolvedFunction instanceof SqlFunction) {
            final SqlOperandTypeChecker typeChecking =
                    new AssignableOperandTypeChecker(argTypes, argNames);
            // ----- FLINK MODIFICATION BEGIN -----
            if (unresolvedFunction.getOperandTypeChecker() != null) {
                final String allowedSignatures =
                        unresolvedFunction
                                .getOperandTypeChecker()
                                .getAllowedSignatures(
                                        unresolvedFunction, unresolvedFunction.getName());
                final String invocation =
                        typeChecking.getAllowedSignatures(
                                unresolvedFunction, unresolvedFunction.getName());
                throw newValidationError(
                        call,
                        EXTRA_RESOURCE.validatorNoFunctionMatch(invocation, allowedSignatures));
            } else {
                // ----- FLINK MODIFICATION END -----
                signature =
                        typeChecking.getAllowedSignatures(
                                unresolvedFunction, unresolvedFunction.getName());
            }
        } else {
            signature = unresolvedFunction.getName();
        }
        throw newValidationError(call, RESOURCE.validatorUnknownFunction(signature));
    }

    protected void inferUnknownTypes(
            RelDataType inferredType, SqlValidatorScope scope, SqlNode node) {
        requireNonNull(inferredType, "inferredType");
        requireNonNull(scope, "scope");
        requireNonNull(node, "node");
        final SqlValidatorScope newScope = scopes.get(node);
        if (newScope != null) {
            scope = newScope;
        }
        boolean isNullLiteral = SqlUtil.isNullLiteral(node, false);
        if ((node instanceof SqlDynamicParam) || isNullLiteral) {
            if (inferredType.equals(unknownType)) {
                if (isNullLiteral) {
                    if (config.typeCoercionEnabled()) {
                        // derive type of null literal
                        deriveType(scope, node);
                        return;
                    } else {
                        throw newValidationError(node, RESOURCE.nullIllegal());
                    }
                } else {
                    throw newValidationError(node, RESOURCE.dynamicParamIllegal());
                }
            }

            // REVIEW:  should dynamic parameter types always be nullable?
            RelDataType newInferredType = typeFactory.createTypeWithNullability(inferredType, true);
            if (SqlTypeUtil.inCharFamily(inferredType)) {
                newInferredType =
                        typeFactory.createTypeWithCharsetAndCollation(
                                newInferredType,
                                getCharset(inferredType),
                                getCollation(inferredType));
            }
            setValidatedNodeType(node, newInferredType);
        } else if (node instanceof SqlNodeList) {
            SqlNodeList nodeList = (SqlNodeList) node;
            if (inferredType.isStruct()) {
                if (inferredType.getFieldCount() != nodeList.size()) {
                    // this can happen when we're validating an INSERT
                    // where the source and target degrees are different;
                    // bust out, and the error will be detected higher up
                    return;
                }
            }
            int i = 0;
            for (SqlNode child : nodeList) {
                RelDataType type;
                if (inferredType.isStruct()) {
                    type = inferredType.getFieldList().get(i).getType();
                    ++i;
                } else {
                    type = inferredType;
                }
                inferUnknownTypes(type, scope, child);
            }
        } else if (node instanceof SqlCase) {
            final SqlCase caseCall = (SqlCase) node;

            final RelDataType whenType =
                    caseCall.getValueOperand() == null ? booleanType : unknownType;
            for (SqlNode sqlNode : caseCall.getWhenOperands()) {
                inferUnknownTypes(whenType, scope, sqlNode);
            }
            RelDataType returnType = deriveType(scope, node);
            for (SqlNode sqlNode : caseCall.getThenOperands()) {
                inferUnknownTypes(returnType, scope, sqlNode);
            }

            SqlNode elseOperand =
                    requireNonNull(caseCall.getElseOperand(), () -> "elseOperand for " + caseCall);
            if (!SqlUtil.isNullLiteral(elseOperand, false)) {
                inferUnknownTypes(returnType, scope, elseOperand);
            } else {
                setValidatedNodeType(elseOperand, returnType);
            }
        } else if (node.getKind() == SqlKind.AS) {
            // For AS operator, only infer the operand not the alias
            inferUnknownTypes(inferredType, scope, ((SqlCall) node).operand(0));
        } else if (node.getKind() == SqlKind.MEASURE) {
            // For MEASURE operator, use the measure scope (which has additional
            // aliases available)
            if (scope instanceof SelectScope) {
                scope = getMeasureScope(((SelectScope) scope).getNode());
            }
            inferUnknownTypes(inferredType, scope, ((SqlCall) node).operand(0));
        } else if (node.isA(SqlKind.QUERY)) {
            // Do not descend into subqueries. Each query (SELECT, VALUES,
            // etc.) calls inferUnknownTypes during its own validation.
        } else if (node instanceof SqlCall) {
            final SqlCall call = (SqlCall) node;
            final SqlOperandTypeInference operandTypeInference =
                    call.getOperator().getOperandTypeInference();
            final SqlCallBinding callBinding = new SqlCallBinding(this, scope, call);
            final List<SqlNode> operands = callBinding.operands();
            final RelDataType[] operandTypes = new RelDataType[operands.size()];
            Arrays.fill(operandTypes, unknownType);
            // TODO:  eventually should assert(operandTypeInference != null)
            // instead; for now just eat it
            if (operandTypeInference != null) {
                operandTypeInference.inferOperandTypes(callBinding, inferredType, operandTypes);
            }
            for (int i = 0; i < operands.size(); ++i) {
                final SqlNode operand = operands.get(i);
                if (operand != null) {
                    inferUnknownTypes(operandTypes[i], scope, operand);
                }
            }
        }
    }

    /**
     * Adds an expression to a select list, ensuring that its alias does not clash with any existing
     * expressions on the list.
     */
    protected void addToSelectList(
            List<SqlNode> list,
            Set<String> aliases,
            List<Map.Entry<String, RelDataType>> fieldList,
            SqlNode exp,
            SelectScope scope,
            final boolean includeSystemVars) {
        final String alias = SqlValidatorUtil.alias(exp);
        String uniqueAlias =
                SqlValidatorUtil.uniquify(alias, aliases, SqlValidatorUtil.EXPR_SUGGESTER);
        if (!Objects.equals(alias, uniqueAlias)) {
            exp = SqlValidatorUtil.addAlias(exp, uniqueAlias);
        }
        ((PairList<String, RelDataType>) fieldList).add(uniqueAlias, deriveType(scope, exp));
        list.add(exp);
    }

    @Override
    public @Nullable String deriveAlias(SqlNode node, int ordinal) {
        return ordinal < 0 ? SqlValidatorUtil.alias(node) : SqlValidatorUtil.alias(node, ordinal);
    }

    protected boolean shouldAllowIntermediateOrderBy() {
        return true;
    }

    private void registerMatchRecognize(
            SqlValidatorScope parentScope,
            SqlValidatorScope usingScope,
            SqlMatchRecognize call,
            SqlNode enclosingNode,
            @Nullable String alias,
            boolean forceNullable) {

        final MatchRecognizeNamespace matchRecognizeNamespace =
                createMatchRecognizeNameSpace(call, enclosingNode);
        registerNamespace(usingScope, alias, matchRecognizeNamespace, forceNullable);

        final MatchRecognizeScope matchRecognizeScope = new MatchRecognizeScope(parentScope, call);
        scopes.put(call, matchRecognizeScope);

        // parse input query
        SqlNode expr = call.getTableRef();
        SqlNode newExpr =
                registerFrom(
                        usingScope,
                        matchRecognizeScope,
                        true,
                        expr,
                        expr,
                        null,
                        null,
                        forceNullable,
                        false);
        if (expr != newExpr) {
            call.setOperand(0, newExpr);
        }
    }

    protected MatchRecognizeNamespace createMatchRecognizeNameSpace(
            SqlMatchRecognize call, SqlNode enclosingNode) {
        return new MatchRecognizeNamespace(this, call, enclosingNode);
    }

    private void registerPivot(
            SqlValidatorScope parentScope,
            SqlValidatorScope usingScope,
            SqlPivot pivot,
            SqlNode enclosingNode,
            @Nullable String alias,
            boolean forceNullable) {
        final PivotNamespace namespace = createPivotNameSpace(pivot, enclosingNode);
        registerNamespace(usingScope, alias, namespace, forceNullable);

        final SqlValidatorScope scope = new PivotScope(parentScope, pivot);
        scopes.put(pivot, scope);

        // parse input query
        SqlNode expr = pivot.query;
        SqlNode newExpr =
                registerFrom(
                        parentScope, scope, true, expr, expr, null, null, forceNullable, false);
        if (expr != newExpr) {
            pivot.setOperand(0, newExpr);
        }
    }

    protected PivotNamespace createPivotNameSpace(SqlPivot call, SqlNode enclosingNode) {
        return new PivotNamespace(this, call, enclosingNode);
    }

    private void registerUnpivot(
            SqlValidatorScope parentScope,
            SqlValidatorScope usingScope,
            SqlUnpivot call,
            SqlNode enclosingNode,
            @Nullable String alias,
            boolean forceNullable) {
        final UnpivotNamespace namespace = createUnpivotNameSpace(call, enclosingNode);
        registerNamespace(usingScope, alias, namespace, forceNullable);

        final SqlValidatorScope scope = new UnpivotScope(parentScope, call);
        scopes.put(call, scope);

        // parse input query
        SqlNode expr = call.query;
        SqlNode newExpr =
                registerFrom(
                        parentScope, scope, true, expr, expr, null, null, forceNullable, false);
        if (expr != newExpr) {
            call.setOperand(0, newExpr);
        }
    }

    protected UnpivotNamespace createUnpivotNameSpace(SqlUnpivot call, SqlNode enclosingNode) {
        return new UnpivotNamespace(this, call, enclosingNode);
    }

    /**
     * Registers a new namespace, and adds it as a child of its parent scope. Derived class can
     * override this method to tinker with namespaces as they are created.
     *
     * @param usingScope Parent scope (which will want to look for things in this namespace)
     * @param alias Alias by which parent will refer to this namespace
     * @param ns Namespace
     * @param forceNullable Whether to force the type of namespace to be nullable
     */
    protected void registerNamespace(
            @Nullable SqlValidatorScope usingScope,
            @Nullable String alias,
            SqlValidatorNamespace ns,
            boolean forceNullable) {
        // FLINK MODIFICATION BEGIN
        namespaces.put(requireNonNull(ns.getNode(), () -> "ns.getNode() for " + ns), ns);
        if (usingScope != null) {
            assert alias != null
                    : "Registering namespace "
                            + ns
                            + ", into scope "
                            + usingScope
                            + ", so alias must not be null";
            usingScope.addChild(ns, alias, forceNullable);
        }
        // FLINK MODIFICATION END
    }

    /**
     * Registers scopes and namespaces implied a relational expression in the FROM clause.
     *
     * <p>{@code parentScope0} and {@code usingScope} are often the same. They differ when the
     * namespace are not visible within the parent. (Example needed.)
     *
     * <p>Likewise, {@code enclosingNode} and {@code node} are often the same. {@code enclosingNode}
     * is the topmost node within the FROM clause, from which any decorations like an alias (<code>
     * AS alias</code>) or a table sample clause are stripped away to get {@code node}. Both are
     * recorded in the namespace.
     *
     * @param parentScope0 Parent scope that this scope turns to in order to resolve objects
     * @param usingScope Scope whose child list this scope should add itself to
     * @param register Whether to register this scope as a child of {@code usingScope}
     * @param node Node which namespace is based on
     * @param enclosingNode Outermost node for namespace, including decorations such as alias and
     *     sample clause
     * @param alias Alias
     * @param extendList Definitions of extended columns
     * @param forceNullable Whether to force the type of namespace to be nullable because it is in
     *     an outer join
     * @param lateral Whether LATERAL is specified, so that items to the left of this in the JOIN
     *     tree are visible in the scope
     * @return registered node, usually the same as {@code node}
     */
    // CHECKSTYLE: OFF
    // CheckStyle thinks this method is too long
    /**
     * Creates a scope for a lateral table: the items to the left of it are visible, but the
     * namespaces registered for the table itself (such as its alias) are not, because they are
     * added after the snapshot is taken.
     */
    private TableScope createLateralTableScope(
            SqlValidatorScope parentScope0, @Nullable SqlValidatorScope usingScope, SqlNode node) {
        SqlValidatorScope s = usingScope;
        while (s instanceof JoinScope) {
            s = ((JoinScope) s).getUsingScope();
        }
        final SqlNode node2 = s != null ? s.getNode() : node;
        final TableScope tableScope = new TableScope(parentScope0, node2);
        // The items to the left of this one are visible, also those before an
        // enclosing join, as "a" in "FROM a, LATERAL (...) CROSS JOIN b".
        // JoinScope propagates each child to the enclosing JoinScope, so the
        // outermost one holds all of them, in FROM-list order.
        SqlValidatorScope outer = usingScope;
        while (outer instanceof JoinScope
                && ((JoinScope) outer).getUsingScope() instanceof JoinScope) {
            outer = ((JoinScope) outer).getUsingScope();
        }
        if (outer instanceof ListScope) {
            for (ScopeChild child : ((ListScope) outer).children) {
                tableScope.addChild(child.namespace, child.name, child.nullable);
            }
        }
        return tableScope;
    }

    private SqlNode registerFrom(
            SqlValidatorScope parentScope0,
            SqlValidatorScope usingScope,
            boolean register,
            final SqlNode node,
            SqlNode enclosingNode,
            @Nullable String alias,
            @Nullable SqlNodeList extendList,
            boolean forceNullable,
            final boolean lateral) {
        final SqlKind kind = node.getKind();

        SqlNode expr;
        SqlNode newExpr;

        // Add an alias if necessary.
        SqlNode newNode = node;
        if (alias == null) {
            switch (kind) {
                case IDENTIFIER:
                case OVER:
                    alias = SqlValidatorUtil.alias(node);
                    if (alias == null) {
                        alias = SqlValidatorUtil.alias(node, nextGeneratedId++);
                    }
                    if (config.identifierExpansion()) {
                        newNode = SqlValidatorUtil.addAlias(node, alias);
                    }
                    break;

                case SELECT:
                case UNION:
                case INTERSECT:
                case EXCEPT:
                case VALUES:
                case UNNEST:
                case OTHER_FUNCTION:
                case COLLECTION_TABLE:
                case PIVOT:
                case UNPIVOT:
                case MATCH_RECOGNIZE:
                case WITH:
                    // give this anonymous construct a name since later
                    // query processing stages rely on it
                    alias = SqlValidatorUtil.alias(node, nextGeneratedId++);
                    if (config.identifierExpansion()) {
                        // Since we're expanding identifiers, we should make the
                        // aliases explicit too, otherwise the expanded query
                        // will not be consistent if we convert back to SQL, e.g.
                        // "select EXPR$1.EXPR$2 from values (1)".
                        newNode = SqlValidatorUtil.addAlias(node, alias);
                    }
                    break;
                default:
                    break;
            }
        }

        final SqlValidatorScope parentScope;
        if (lateral) {
            parentScope = createLateralTableScope(parentScope0, usingScope, node);
        } else {
            parentScope = parentScope0;
        }

        SqlCall call;
        SqlNode operand;
        SqlNode newOperand;

        switch (kind) {
            case AS:
                call = (SqlCall) node;
                if (alias == null) {
                    alias = String.valueOf(call.operand(1));
                }
                expr = call.operand(0);
                final boolean needAliasNamespace =
                        call.operandCount() > 2
                                || expr.getKind() == SqlKind.VALUES
                                || expr.getKind() == SqlKind.UNNEST
                                || expr.getKind() == SqlKind.COLLECTION_TABLE
                                || expr.getKind() == SqlKind.JOIN;
                // For an aliased join, the join's children must not be visible outside
                // the alias. Prevent JoinScope.addChild from propagating children to
                // the using scope by using parentScope.
                final SqlValidatorScope exprUsingScope =
                        expr.getKind() == SqlKind.JOIN ? parentScope : usingScope;
                newExpr =
                        registerFrom(
                                parentScope,
                                exprUsingScope,
                                !needAliasNamespace,
                                expr,
                                enclosingNode,
                                alias,
                                extendList,
                                forceNullable,
                                lateral);
                if (newExpr != expr) {
                    call.setOperand(0, newExpr);
                }

                // If alias has a column list, introduce a namespace to translate
                // column names. We skipped registering it just now.
                if (needAliasNamespace) {
                    registerNamespace(
                            usingScope,
                            alias,
                            new AliasNamespace(this, call, enclosingNode),
                            forceNullable);
                }
                return node;

            case MATCH_RECOGNIZE:
                registerMatchRecognize(
                        parentScope,
                        usingScope,
                        (SqlMatchRecognize) node,
                        enclosingNode,
                        alias,
                        forceNullable);
                return newNode;

            case PIVOT:
                registerPivot(
                        parentScope,
                        usingScope,
                        (SqlPivot) node,
                        enclosingNode,
                        alias,
                        forceNullable);
                return node;

            case UNPIVOT:
                registerUnpivot(
                        parentScope,
                        usingScope,
                        (SqlUnpivot) node,
                        enclosingNode,
                        alias,
                        forceNullable);
                return node;

            case TABLESAMPLE:
                call = (SqlCall) node;
                expr = call.operand(0);
                newExpr =
                        registerFrom(
                                parentScope,
                                usingScope,
                                true,
                                expr,
                                enclosingNode,
                                alias,
                                extendList,
                                forceNullable,
                                lateral);
                if (newExpr != expr) {
                    call.setOperand(0, newExpr);
                }
                return node;

            case JOIN:
                final SqlJoin join = (SqlJoin) node;
                final JoinScope joinScope = new JoinScope(parentScope, usingScope, join);
                scopes.put(join, joinScope);
                final SqlNode left = join.getLeft();
                final SqlNode right = join.getRight();
                boolean forceLeftNullable = false;
                boolean forceRightNullable = false;
                switch (join.getJoinType()) {
                    case LEFT:
                    case LEFT_ASOF:
                        forceRightNullable = true;
                        break;
                    case RIGHT:
                        forceLeftNullable = true;
                        break;
                    case FULL:
                        forceLeftNullable = true;
                        forceRightNullable = true;
                        break;
                    default:
                        break;
                }
                // joinScope resolves this join's ON condition, which reads the rows its
                // inputs produced. JoinScope adds the padding when it passes a child on to
                // the enclosing scope, which does see this join's output.
                joinScope.setRegisteringNullPaddedSide(forceLeftNullable);
                final SqlNode newLeft =
                        registerFrom(
                                parentScope,
                                joinScope,
                                true,
                                left,
                                left,
                                null,
                                null,
                                false,
                                lateral);
                if (newLeft != left) {
                    join.setLeft(newLeft);
                }
                joinScope.setRegisteringNullPaddedSide(forceRightNullable);
                final SqlNode newRight =
                        registerFrom(
                                parentScope,
                                joinScope,
                                true,
                                right,
                                right,
                                null,
                                null,
                                false,
                                lateral);
                if (newRight != right) {
                    join.setRight(newRight);
                }
                joinScope.setRegisteringNullPaddedSide(false);
                scopes.putIfAbsent(stripAs(join.getRight()), parentScope);
                scopes.putIfAbsent(stripAs(join.getLeft()), parentScope);
                registerSubQueries(joinScope, join.getCondition());
                if (join.getJoinType() == JoinType.ASOF
                        || join.getJoinType() == JoinType.LEFT_ASOF) {
                    registerSubQueries(joinScope, ((SqlAsofJoin) join).getMatchCondition());
                }
                final JoinNamespace joinNamespace = new JoinNamespace(this, join);
                registerNamespace(null, null, joinNamespace, forceNullable);
                return join;

            case IDENTIFIER:
                final SqlIdentifier id = (SqlIdentifier) node;
                final IdentifierNamespace newNs =
                        new IdentifierNamespace(this, id, extendList, enclosingNode, parentScope);
                registerNamespace(register ? usingScope : null, alias, newNs, forceNullable);
                if (tableScope == null) {
                    tableScope = new TableScope(parentScope, node);
                }
                tableScope.addChild(newNs, requireNonNull(alias, "alias"), forceNullable);
                if (extendList != null && !extendList.isEmpty()) {
                    return enclosingNode;
                }
                return newNode;

            case LATERAL:
                // ----- FLINK MODIFICATION BEGIN -----
                SqlBasicCall sbc = (SqlBasicCall) node;
                newOperand =
                        registerFrom(
                                parentScope,
                                usingScope,
                                register,
                                ((SqlCall) node).operand(0),
                                enclosingNode,
                                alias,
                                extendList,
                                forceNullable,
                                true);
                sbc.setOperand(0, newOperand);
                // Use a scope that contains only the items to the left of this one;
                // the namespace registered for this lateral table itself (such as its
                // alias) must not be visible when resolving its arguments.
                scopes.put(node, createLateralTableScope(parentScope, usingScope, node));
                return sbc;
            // ----- FLINK MODIFICATION END -----

            case COLLECTION_TABLE:
                call = (SqlCall) node;
                operand = call.operand(0);
                newOperand =
                        registerFrom(
                                parentScope,
                                usingScope,
                                register,
                                operand,
                                enclosingNode,
                                alias,
                                extendList,
                                forceNullable,
                                lateral);
                if (newOperand != operand) {
                    call.setOperand(0, newOperand);
                }
                // If the operator is SqlWindowTableFunction, restricts the scope as
                // its first operand's (the table) scope.
                if (operand instanceof SqlBasicCall) {
                    final SqlBasicCall call1 = (SqlBasicCall) operand;
                    final SqlOperator op = call1.getOperator();
                    if (op instanceof SqlWindowTableFunction
                            && call1.operand(0).getKind() == SqlKind.SELECT) {
                        scopes.put(node, getSelectScope(call1.operand(0)));
                        return newNode;
                    }

                    // Related to CALCITE-4077
                    // ----- FLINK MODIFICATION BEGIN -----
                    FlinkSqlCallBinding binding =
                            new FlinkSqlCallBinding(this, getEmptyScope(), call1);
                    if (op instanceof SqlVectorSearchTableFunction
                            && binding.operand(0)
                                    .isA(
                                            new HashSet<>(
                                                    Collections.singletonList(SqlKind.SELECT)))) {
                        boolean queryColumnIsNotLiteral =
                                binding.operand(2).getKind() != SqlKind.LITERAL;
                        if (!queryColumnIsNotLiteral && !lateral) {
                            throw new ValidationException(
                                    "The query column is not literal, please use LATERAL TABLE to"
                                            + " run VECTOR_SEARCH.");
                        }
                        SqlValidatorScope scope = getSelectScope((SqlSelect) binding.operand(0));
                        scopes.put(enclosingNode, scope);
                        return newNode;
                    }
                    // ----- FLINK MODIFICATION END -----
                }
                // The scope used to resolve the collection table's arguments must
                // contain the items registered before it, but not the collection
                // table's own namespace. parentScope provides exactly that.
                scopes.put(node, parentScope);
                return newNode;

            case UNNEST:
                if (!lateral) {
                    return registerFrom(
                            parentScope,
                            usingScope,
                            register,
                            node,
                            enclosingNode,
                            alias,
                            extendList,
                            forceNullable,
                            true);
                }
            // fall through
            case SELECT:
            case UNION:
            case INTERSECT:
            case EXCEPT:
            case VALUES:
            case WITH:
            case OTHER_FUNCTION:
            case FROM_QUERY:
            case PIPE_CALL:
                if (alias == null) {
                    alias = SqlValidatorUtil.alias(node, nextGeneratedId++);
                }
                registerQuery(
                        parentScope,
                        register ? usingScope : null,
                        node,
                        enclosingNode,
                        alias,
                        forceNullable);
                return newNode;

            case PIPE_INPUT:
                registerNamespace(
                        register ? usingScope : null,
                        SqlValidatorUtil.alias(node, nextGeneratedId++),
                        new PipeInputNamespace(this, (SqlPipeInput) node, enclosingNode),
                        forceNullable);
                return newNode;

            case OVER:
                if (!shouldAllowOverRelation()) {
                    throw Util.unexpected(kind);
                }
                call = (SqlCall) node;
                final OverScope overScope = new OverScope(usingScope, call);
                scopes.put(call, overScope);
                operand = call.operand(0);
                newOperand =
                        registerFrom(
                                parentScope,
                                overScope,
                                true,
                                operand,
                                enclosingNode,
                                alias,
                                extendList,
                                forceNullable,
                                lateral);
                if (newOperand != operand) {
                    call.setOperand(0, newOperand);
                }

                for (ScopeChild child : overScope.children) {
                    registerNamespace(
                            register ? usingScope : null,
                            child.name,
                            child.namespace,
                            forceNullable);
                }

                return newNode;

            case TABLE_REF:
                call = (SqlCall) node;
                registerFrom(
                        parentScope,
                        usingScope,
                        register,
                        call.operand(0),
                        enclosingNode,
                        alias,
                        extendList,
                        forceNullable,
                        lateral);
                if (extendList != null && !extendList.isEmpty()) {
                    return enclosingNode;
                }
                return newNode;

            case EXTEND:
                final SqlCall extend = (SqlCall) node;
                return registerFrom(
                        parentScope,
                        usingScope,
                        true,
                        extend.getOperandList().get(0),
                        extend,
                        alias,
                        (SqlNodeList) extend.getOperandList().get(1),
                        forceNullable,
                        lateral);

            case SNAPSHOT:
                call = (SqlCall) node;
                operand = call.operand(0);
                newOperand =
                        registerFrom(
                                parentScope,
                                usingScope,
                                register,
                                operand,
                                enclosingNode,
                                alias,
                                extendList,
                                forceNullable,
                                lateral);
                if (newOperand != operand) {
                    call.setOperand(0, newOperand);
                }
                // Put the usingScope which can be a JoinScope
                // or a SelectScope, in order to see the left items
                // of the JOIN tree.
                scopes.put(node, usingScope);
                return newNode;

            default:
                throw Util.unexpected(kind);
        }
    }

    // CHECKSTYLE: ON

    protected boolean shouldAllowOverRelation() {
        return false;
    }

    /**
     * Creates a namespace for a <code>SELECT</code> node. Derived class may override this factory
     * method.
     *
     * @param select Select node
     * @param enclosingNode Enclosing node
     * @return Select namespace
     */
    protected SelectNamespace createSelectNamespace(SqlSelect select, SqlNode enclosingNode) {
        return new SelectNamespace(this, select, enclosingNode);
    }

    /**
     * Creates a namespace for a set operation (<code>UNION</code>, <code>
     * INTERSECT</code>, or <code>EXCEPT</code>). Derived class may override this factory method.
     *
     * @param call Call to set operation
     * @param enclosingNode Enclosing node
     * @return Set operation namespace
     */
    protected SetopNamespace createSetopNamespace(SqlCall call, SqlNode enclosingNode) {
        return new SetopNamespace(this, call, enclosingNode);
    }

    /**
     * Registers a query in a parent scope.
     *
     * @param parentScope Parent scope which this scope turns to in order to resolve objects
     * @param usingScope Scope whose child list this scope should add itself to
     * @param node Query node
     * @param alias Name of this query within its parent. Must be specified if usingScope != null
     */
    protected void registerQuery(
            SqlValidatorScope parentScope,
            @Nullable SqlValidatorScope usingScope,
            SqlNode node,
            SqlNode enclosingNode,
            @Nullable String alias,
            boolean forceNullable) {
        checkArgument(usingScope == null || alias != null);
        registerQuery(parentScope, usingScope, node, enclosingNode, alias, forceNullable, true);
    }

    /**
     * Returns the first call in an expression that matches a predicate, or null; does not look into
     * sub-queries.
     */
    private static @Nullable SqlCall findCallOutsideQueries(
            SqlNode node, Predicate<SqlCall> predicate) {
        try {
            node.accept(
                    new SqlBasicVisitor<@Nullable Void>() {
                        @Override
                        public @Nullable Void visit(SqlCall call) {
                            if (predicate.test(call)) {
                                throw new Util.FoundOne(call);
                            }
                            if (call.isA(SqlKind.QUERY)) {
                                return null;
                            }
                            return super.visit(call);
                        }
                    });
            return null;
        } catch (Util.FoundOne e) {
            return (SqlCall) requireNonNull(e.getNode());
        }
    }

    /**
     * Throws if an expression contains a sub-query, an aggregate, or a windowed aggregate, none of
     * which a lambda body can contain.
     *
     * @param node Expression in a lambda body
     * @param errorNode Node to report, or null to report the illegal call
     */
    private void checkLegalInLambda(SqlNode node, @Nullable SqlNode errorNode) {
        final SqlCall call =
                findCallOutsideQueries(
                        node,
                        c ->
                                c.isA(SqlKind.QUERY)
                                        || c.getKind() == SqlKind.OVER
                                        || c.getOperator().isAggregator());
        if (call != null) {
            throw newValidationError(
                    Util.first(errorNode, call),
                    call.isA(SqlKind.QUERY)
                            ? RESOURCE.subQueryIllegalInLambda()
                            : call.getKind() == SqlKind.OVER
                                    ? RESOURCE.windowedAggregateIllegalInLambda()
                                    : RESOURCE.aggregateIllegalInLambda());
        }
    }

    /**
     * Registers a query in a parent scope.
     *
     * @param parentScope Parent scope which this scope turns to in order to resolve objects
     * @param usingScope Scope whose child list this scope should add itself to
     * @param node Query node
     * @param alias Name of this query within its parent. Must be specified if usingScope != null
     * @param checkUpdate if true, validate that the update feature is supported if validating the
     *     update statement
     */
    private void registerQuery(
            SqlValidatorScope parentScope,
            @Nullable SqlValidatorScope usingScope,
            SqlNode node,
            SqlNode enclosingNode,
            @Nullable String alias,
            boolean forceNullable,
            boolean checkUpdate) {
        requireNonNull(node, "node");
        requireNonNull(enclosingNode, "enclosingNode");
        checkArgument(usingScope == null || alias != null);

        SqlCall call;
        List<SqlNode> operands;
        switch (node.getKind()) {
            case FROM_QUERY:
            case PIPE_CALL:
                registerPipe(
                        parentScope,
                        usingScope,
                        (SqlPipeQuery) node,
                        enclosingNode,
                        alias,
                        forceNullable);
                break;

            case SELECT:
                final SqlSelect select = (SqlSelect) node;
                final SelectNamespace selectNs = createSelectNamespace(select, enclosingNode);
                registerNamespace(usingScope, alias, selectNs, forceNullable);
                final SqlValidatorScope windowParentScope = first(usingScope, parentScope);
                SelectScope selectScope = new SelectScope(parentScope, windowParentScope, select);
                scopes.put(select, selectScope);

                // Start by registering the WHERE clause
                clauseScopes.put(IdPair.of(select, Clause.WHERE), selectScope);
                registerOperandSubQueries(selectScope, select, SqlSelect.WHERE_OPERAND);

                // Register subqueries in the QUALIFY clause
                registerOperandSubQueries(selectScope, select, SqlSelect.QUALIFY_OPERAND);

                // Register FROM with the inherited scope 'parentScope', not
                // 'selectScope', otherwise tables in the FROM clause would be
                // able to see each other.
                final SqlNode from = select.getFrom();
                if (from != null) {
                    final SqlNode newFrom =
                            registerFrom(
                                    parentScope,
                                    selectScope,
                                    true,
                                    from,
                                    from,
                                    null,
                                    null,
                                    false,
                                    false);
                    if (newFrom != from) {
                        select.setFrom(newFrom);
                    }
                }

                // If this is an aggregate query, the SELECT list and HAVING
                // clause use a different scope, where you can only reference
                // columns which are in the GROUP BY clause.
                final SqlValidatorScope selectScope2 =
                        isAggregate(select)
                                ? new AggregatingSelectScope(selectScope, select, false)
                                : selectScope;
                clauseScopes.put(IdPair.of(select, Clause.SELECT), selectScope2);
                clauseScopes.put(
                        IdPair.of(select, Clause.MEASURE), new MeasureScope(selectScope, select));
                if (select.getGroup() != null) {
                    GroupByScope groupByScope =
                            new GroupByScope(selectScope, select.getGroup(), select);
                    clauseScopes.put(IdPair.of(select, Clause.GROUP_BY), groupByScope);
                    registerSubQueries(groupByScope, select.getGroup());
                }
                registerOperandSubQueries(selectScope2, select, SqlSelect.HAVING_OPERAND);
                registerSubQueries(selectScope2, SqlNonNullableAccessors.getSelectList(select));
                final SqlNodeList orderList = select.getOrderList();
                if (orderList != null) {
                    // If the query is 'SELECT DISTINCT', restrict the columns
                    // available to the ORDER BY clause.
                    // DISTINCT ON is an exception: ORDER BY may reference columns
                    // not in the SELECT list.
                    final SqlValidatorScope selectScope3 =
                            (select.isDistinct() && !select.isDistinctOn())
                                    ? new AggregatingSelectScope(selectScope, select, true)
                                    : selectScope2;
                    OrderByScope orderScope = new OrderByScope(selectScope3, orderList, select);
                    clauseScopes.put(IdPair.of(select, Clause.ORDER), orderScope);
                    registerSubQueries(orderScope, orderList);

                    if (!isAggregate(select)) {
                        // Since this is not an aggregate query,
                        // there cannot be any aggregates in the ORDER BY clause.
                        SqlNode agg = aggFinder.findAgg(orderList);
                        if (agg != null) {
                            throw newValidationError(agg, RESOURCE.aggregateIllegalInOrderBy());
                        }
                    }
                }
                break;

            case INTERSECT:
                validateFeature(RESOURCE.sQLFeature_F302(), node.getParserPosition());
                registerSetop(parentScope, usingScope, node, node, alias, forceNullable);
                break;

            case EXCEPT:
                validateFeature(RESOURCE.sQLFeature_E071_03(), node.getParserPosition());
                registerSetop(parentScope, usingScope, node, node, alias, forceNullable);
                break;

            case UNION:
                registerSetop(parentScope, usingScope, node, enclosingNode, alias, forceNullable);
                break;

            case LAMBDA:
                call = (SqlCall) node;
                SqlLambdaScope lambdaScope = new SqlLambdaScope(parentScope, (SqlLambda) call);
                scopes.put(call, lambdaScope);
                final LambdaNamespace lambdaNamespace =
                        new LambdaNamespace(this, (SqlLambda) call, node);
                registerNamespace(usingScope, alias, lambdaNamespace, forceNullable);
                // Reject sub-queries before they are registered and validated
                final SqlCall query =
                        findCallOutsideQueries(
                                ((SqlLambda) call).getExpression(), c -> c.isA(SqlKind.QUERY));
                if (query != null) {
                    throw newValidationError(query, RESOURCE.subQueryIllegalInLambda());
                }
                // Register sub-queries inside the body under lambdaScope, so that
                // nested lambdas can resolve outer lambda parameters.
                registerOperandSubQueries(lambdaScope, call, 1);
                break;

            case WITH:
                registerWith(
                        parentScope,
                        usingScope,
                        (SqlWith) node,
                        enclosingNode,
                        alias,
                        forceNullable,
                        checkUpdate);
                break;

            case VALUES:
                call = (SqlCall) node;
                scopes.put(call, parentScope);
                final TableConstructorNamespace tableConstructorNamespace =
                        new TableConstructorNamespace(this, call, parentScope, enclosingNode);
                registerNamespace(usingScope, alias, tableConstructorNamespace, forceNullable);
                operands = call.getOperandList();
                for (int i = 0; i < operands.size(); ++i) {
                    assert operands.get(i).getKind() == SqlKind.ROW;

                    // FIXME jvs 9-Feb-2005:  Correlation should
                    // be illegal in these sub-queries.  Same goes for
                    // any non-lateral SELECT in the FROM list.
                    registerOperandSubQueries(parentScope, call, i);
                }
                break;

            case INSERT:
                SqlInsert insertCall = (SqlInsert) node;
                InsertNamespace insertNs =
                        new InsertNamespace(this, insertCall, enclosingNode, parentScope);
                registerNamespace(usingScope, null, insertNs, forceNullable);
                registerQuery(
                        parentScope,
                        usingScope,
                        insertCall.getSource(),
                        enclosingNode,
                        null,
                        false);
                break;

            case DELETE:
                SqlDelete deleteCall = (SqlDelete) node;
                DeleteNamespace deleteNs =
                        new DeleteNamespace(this, deleteCall, enclosingNode, parentScope);
                registerNamespace(usingScope, null, deleteNs, forceNullable);
                registerQuery(
                        parentScope,
                        usingScope,
                        SqlNonNullableAccessors.getSourceSelect(deleteCall),
                        enclosingNode,
                        null,
                        false);
                break;

            case UPDATE:
                if (checkUpdate) {
                    validateFeature(RESOURCE.sQLFeature_E101_03(), node.getParserPosition());
                }
                SqlUpdate updateCall = (SqlUpdate) node;
                UpdateNamespace updateNs =
                        new UpdateNamespace(this, updateCall, enclosingNode, parentScope);
                registerNamespace(usingScope, null, updateNs, forceNullable);
                registerQuery(
                        parentScope,
                        usingScope,
                        SqlNonNullableAccessors.getSourceSelect(updateCall),
                        enclosingNode,
                        null,
                        false);
                break;

            case MERGE:
                validateFeature(RESOURCE.sQLFeature_F312(), node.getParserPosition());
                SqlMerge mergeCall = (SqlMerge) node;
                MergeNamespace mergeNs =
                        new MergeNamespace(this, mergeCall, enclosingNode, parentScope);
                registerNamespace(usingScope, null, mergeNs, forceNullable);
                registerQuery(
                        parentScope,
                        usingScope,
                        SqlNonNullableAccessors.getSourceSelect(mergeCall),
                        enclosingNode,
                        null,
                        false);

                // update call can reference either the source table reference
                // or the target table, so set its parent scope to the merge's
                // source select; when validating the update, skip the feature
                // validation check
                SqlUpdate mergeUpdateCall = mergeCall.getUpdateCall();
                if (mergeUpdateCall != null) {
                    registerQuery(
                            getScope(
                                    SqlNonNullableAccessors.getSourceSelect(mergeCall),
                                    Clause.WHERE),
                            null,
                            mergeUpdateCall,
                            enclosingNode,
                            null,
                            false,
                            false);
                }
                SqlInsert mergeInsertCall = mergeCall.getInsertCall();
                if (mergeInsertCall != null) {
                    registerQuery(parentScope, null, mergeInsertCall, enclosingNode, null, false);
                }
                break;

            case UNNEST:
                call = (SqlCall) node;
                final UnnestNamespace unnestNs =
                        new UnnestNamespace(this, call, parentScope, enclosingNode);
                registerNamespace(usingScope, alias, unnestNs, forceNullable);
                registerOperandSubQueries(parentScope, call, 0);
                scopes.put(node, parentScope);
                break;
            case OTHER_FUNCTION:
                call = (SqlCall) node;
                ProcedureNamespace procNs =
                        new ProcedureNamespace(this, parentScope, call, enclosingNode);
                registerNamespace(usingScope, alias, procNs, forceNullable);
                registerSubQueries(parentScope, call);
                break;

            case MULTISET_QUERY_CONSTRUCTOR:
            case MULTISET_VALUE_CONSTRUCTOR:
                validateFeature(RESOURCE.sQLFeature_S271(), node.getParserPosition());
                call = (SqlCall) node;
                CollectScope cs = new CollectScope(parentScope, usingScope, call);
                final CollectNamespace tableConstructorNs =
                        new CollectNamespace(call, cs, enclosingNode);
                final String alias2 = SqlValidatorUtil.alias(node, nextGeneratedId++);
                registerNamespace(usingScope, alias2, tableConstructorNs, forceNullable);
                operands = call.getOperandList();
                for (int i = 0; i < operands.size(); i++) {
                    registerOperandSubQueries(parentScope, call, i);
                }
                break;

            default:
                throw Util.unexpected(node.getKind());
        }
    }

    /** Registers a query written in pipe syntax. */
    private void registerPipe(
            SqlValidatorScope parentScope,
            @Nullable SqlValidatorScope usingScope,
            SqlPipeQuery node,
            SqlNode enclosingNode,
            @Nullable String alias,
            boolean forceNullable) {
        if (node instanceof SqlPipeCall) {
            // PipeNamespace decides, when it is validated, what this operator sees
            // of its input.
            final SqlNode input = ((SqlPipeCall) node).getQuery();
            registerQuery(parentScope, null, input, input, null, false);
        }
        // Register the pipe query's surrogate SELECT (see
        // SqlPipeQuery#surrogateSelect) as if it were the query. This is what lets
        // a pipe query reuse the validation of SELECT.
        final SqlSelect surrogate = node.surrogateSelect();
        registerQuery(parentScope, null, surrogate, node, null, false);
        // Associate this node with the scope created for its surrogate, so it
        // can be found by e.g. validateInsert.
        scopes.put(node, getSelectScope(surrogate));
        registerNamespace(
                usingScope,
                alias,
                new PipeNamespace(this, node, surrogate, parentScope, enclosingNode),
                forceNullable);
    }

    /**
     * Returns the scope children that an operator applied to {@code input} can see. At the time
     * this is called, {@code input} has already been validated.
     */
    List<ScopeChild> pipeChildren(SqlNode input) {
        final SqlValidatorNamespace ns = getNamespaceOrThrow(input);
        if (ns instanceof PipeNamespace) {
            return ((PipeNamespace) ns).outChildren();
        }
        return singleAnonymousScopeChild(input, ns);
    }

    /**
     * Returns a single scope child for {@code node}, under a generated alias, so that its columns
     * are visible but the table aliases are not.
     */
    List<ScopeChild> singleAnonymousScopeChild(SqlNode node, SqlValidatorNamespace ns) {
        return ImmutableList.of(
                new ScopeChild(0, SqlValidatorUtil.alias(node, nextGeneratedId++), ns, false));
    }

    private void registerSetop(
            SqlValidatorScope parentScope,
            @Nullable SqlValidatorScope usingScope,
            SqlNode node,
            SqlNode enclosingNode,
            @Nullable String alias,
            boolean forceNullable) {
        SqlCall call = (SqlCall) node;
        final SetopNamespace setopNamespace = createSetopNamespace(call, enclosingNode);
        registerNamespace(usingScope, alias, setopNamespace, forceNullable);

        // A setop is in the same scope as its parent.
        scopes.put(call, parentScope);
        SqlValidatorScope recursiveScope = parentScope;
        if (enclosingNode.getKind() == SqlKind.WITH_ITEM) {
            if (node.getKind() != SqlKind.UNION) {
                throw newValidationError(node, RESOURCE.recursiveWithMustHaveUnionSetOp());
            } else if (call.getOperandList().size() > 2) {
                throw newValidationError(node, RESOURCE.recursiveWithMustHaveTwoChildUnionSetOp());
            }
            final WithScope scope = (WithScope) scopes.get(enclosingNode);
            // recursive scope is only set for the recursive queries.
            recursiveScope =
                    scope != null && scope.recursiveScope != null
                            ? requireNonNull(scope.recursiveScope)
                            : parentScope;
        }
        for (int i = 0; i < call.getOperandList().size(); i++) {
            SqlNode operand = call.getOperandList().get(i);
            SqlValidatorScope scope = i == 0 ? parentScope : recursiveScope;
            registerQuery(scope, null, operand, operand, null, false);
        }
    }

    private void registerWith(
            SqlValidatorScope parentScope,
            @Nullable SqlValidatorScope usingScope,
            SqlWith with,
            SqlNode enclosingNode,
            @Nullable String alias,
            boolean forceNullable,
            boolean checkUpdate) {
        final WithNamespace withNamespace = new WithNamespace(this, with, enclosingNode);
        registerNamespace(usingScope, alias, withNamespace, forceNullable);
        scopes.put(with, parentScope);

        SqlValidatorScope scope = parentScope;
        for (int i = 0; i < with.withList.size(); i++) {
            SqlWithItem withItem = (SqlWithItem) with.withList.get(i);
            final SqlSearchClause searchClause = withItem.searchClause;
            if (searchClause != null && !withItem.recursive.booleanValue()) {
                throw newValidationError(
                        searchClause, RESOURCE.recursiveClauseRequiresRecursive("SEARCH"));
            }
            final SqlCycleClause cycleClause = withItem.cycleClause;
            if (cycleClause != null && !withItem.recursive.booleanValue()) {
                throw newValidationError(
                        cycleClause, RESOURCE.recursiveClauseRequiresRecursive("CYCLE"));
            }
            SqlValidatorScope withScope =
                    registerWithItem(scope, with, withItem, enclosingNode, alias, forceNullable);
            if (cycleClause != null || searchClause != null) {
                // Validate and expand the user's projection before adding the generated
                // columns. In particular, SELECT * must not pick up generated columns.
                validateWithItem(withItem);
                withItem = RecursiveWithRewriter.rewrite(this, scope, withItem);
                with.withList.set(i, withItem);
                withScope =
                        registerWithItem(
                                scope, with, withItem, enclosingNode, alias, forceNullable);
            }
            scope = withScope;
        }
        registerQuery(scope, null, with.body, enclosingNode, alias, forceNullable, checkUpdate);
    }

    private SqlValidatorScope registerWithItem(
            SqlValidatorScope scope,
            SqlWith with,
            SqlWithItem withItem,
            SqlNode enclosingNode,
            @Nullable String alias,
            boolean forceNullable) {
        final boolean recursive = withItem.recursive.booleanValue();
        final SqlValidatorScope withScope =
                new WithScope(
                        scope,
                        withItem,
                        recursive ? new WithRecursiveScope(scope, withItem) : null);
        scopes.put(withItem, withScope);
        registerQuery(
                scope,
                null,
                withItem.query,
                recursive ? withItem : with,
                withItem.name.getSimple(),
                forceNullable);
        registerNamespace(null, alias, new WithItemNamespace(this, withItem, enclosingNode), false);
        return withScope;
    }

    @Override
    public boolean isAggregate(SqlSelect select) {
        if (getAggregate(select) != null) {
            return true;
        }
        // Also when nested window aggregates are present
        for (SqlCall call : overFinder.findAll(SqlNonNullableAccessors.getSelectList(select))) {
            assert call.getKind() == SqlKind.OVER;
            if (isNestedAggregateWindow(call.operand(0))) {
                return true;
            }
            if (isOverAggregateWindow(call.operand(1))) {
                return true;
            }
        }
        return false;
    }

    protected boolean isNestedAggregateWindow(SqlNode node) {
        AggFinder nestedAggFinder =
                new AggFinder(opTab, false, false, false, aggFinder, catalogReader.nameMatcher());
        return nestedAggFinder.findAgg(node) != null;
    }

    protected boolean isOverAggregateWindow(SqlNode node) {
        return aggFinder.findAgg(node) != null;
    }

    /**
     * Returns the parse tree node (GROUP BY, HAVING, or an aggregate function call) that causes
     * {@code select} to be an aggregate query, or null if it is not an aggregate query.
     *
     * <p>The node is useful context for error messages, but you cannot assume that the node is the
     * only aggregate function.
     */
    protected @Nullable SqlNode getAggregate(SqlSelect select) {
        SqlNode node = select.getGroup();
        if (node != null) {
            return node;
        }
        node = select.getHaving();
        if (node != null) {
            return node;
        }
        return getAgg(select);
    }

    /** If there is at least one call to an aggregate function, returns the first. */
    private @Nullable SqlNode getAgg(SqlSelect select) {
        final SelectScope selectScope = getRawSelectScope(select);
        if (selectScope != null) {
            final List<SqlNode> selectList = selectScope.getExpandedSelectList();
            if (selectList != null) {
                return aggFinder.findAgg(selectList);
            }
        }
        return aggFinder.findAgg(SqlNonNullableAccessors.getSelectList(select));
    }

    @Deprecated
    @Override
    public boolean isAggregate(SqlNode selectNode) {
        return aggFinder.findAgg(selectNode) != null;
    }

    private void validateNodeFeature(SqlNode node) {
        switch (node.getKind()) {
            case MULTISET_VALUE_CONSTRUCTOR:
                validateFeature(RESOURCE.sQLFeature_S271(), node.getParserPosition());
                break;
            default:
                break;
        }
    }

    private void registerSubQueries(SqlValidatorScope parentScope, @Nullable SqlNode node) {
        if (node == null) {
            return;
        }
        if (node.getKind().belongsTo(SqlKind.QUERY)
                || node.getKind() == SqlKind.LAMBDA
                || node.getKind() == SqlKind.MULTISET_QUERY_CONSTRUCTOR
                || node.getKind() == SqlKind.MULTISET_VALUE_CONSTRUCTOR) {
            registerQuery(parentScope, null, node, node, null, false);
        } else if (node instanceof SqlCall) {
            validateNodeFeature(node);
            SqlCall call = (SqlCall) node;
            for (int i = 0; i < call.operandCount(); i++) {
                registerOperandSubQueries(parentScope, call, i);
            }
        } else if (node instanceof SqlNodeList) {
            SqlNodeList list = (SqlNodeList) node;
            for (int i = 0, count = list.size(); i < count; i++) {
                SqlNode listNode = list.get(i);
                if (listNode.getKind().belongsTo(SqlKind.QUERY)) {
                    listNode =
                            SqlStdOperatorTable.SCALAR_QUERY.createCall(
                                    listNode.getParserPosition(), listNode);
                    list.set(i, listNode);
                }
                registerSubQueries(parentScope, listNode);
            }
        } else {
            // atomic node -- can be ignored
        }
    }

    /**
     * Registers any sub-queries inside a given call operand, and converts the operand to a scalar
     * sub-query if the operator requires it.
     *
     * @param parentScope Parent scope
     * @param call Call
     * @param operandOrdinal Ordinal of operand within call
     * @see SqlOperator#argumentMustBeScalar(int)
     */
    private void registerOperandSubQueries(
            SqlValidatorScope parentScope, SqlCall call, int operandOrdinal) {
        SqlNode operand = call.operand(operandOrdinal);
        if (operand == null) {
            return;
        }
        if (operand.getKind().belongsTo(SqlKind.QUERY)
                && call.getOperator().argumentMustBeScalar(operandOrdinal)) {
            operand =
                    SqlStdOperatorTable.SCALAR_QUERY.createCall(
                            operand.getParserPosition(), operand);
            call.setOperand(operandOrdinal, operand);
        }
        registerSubQueries(parentScope, operand);
    }

    @Override
    public void validateIdentifier(SqlIdentifier id, SqlValidatorScope scope) {
        final SqlQualified fqId = scope.fullyQualify(id);
        if (this.config.columnReferenceExpansion()) {
            // NOTE jvs 9-Apr-2007: this doesn't cover ORDER BY, which has its
            // own ideas about qualification.
            id.assignNamesFrom(fqId.identifier);
        } else {
            Util.discard(fqId);
        }
    }

    @SuppressWarnings("deprecation") // [CALCITE-6598]
    @Override
    public void validateLiteral(SqlLiteral literal) {
        switch (literal.getTypeName()) {
            case DECIMAL:
                // Accept any decimal value that does not exceed the max
                // precision and scale of the type system.
                final RelDataTypeSystem typeSystem = getTypeFactory().getTypeSystem();
                final BigDecimal bd = literal.getValueAs(BigDecimal.class);
                final BigDecimal noTrailingZeros = bd.stripTrailingZeros();
                // If we don't strip trailing zeros we may reject values such as 1.000....0.

                final int maxPrecision = typeSystem.getMaxPrecision(SqlTypeName.DECIMAL);
                if (noTrailingZeros.precision() > maxPrecision) {
                    throw newValidationError(
                            literal, RESOURCE.numberLiteralOutOfRange(bd.toString()));
                }

                final int maxScale = typeSystem.getMaxNumericScale();
                if (noTrailingZeros.scale() > maxScale) {
                    throw newValidationError(
                            literal, RESOURCE.numberLiteralOutOfRange(bd.toString()));
                }
                break;

            case DOUBLE:
            case FLOAT:
            case REAL:
                validateLiteralAsDouble(literal);
                break;

            case BINARY:
                final BitString bitString = literal.getValueAs(BitString.class);
                if ((bitString.getBitCount() % 8) != 0) {
                    throw newValidationError(literal, RESOURCE.binaryLiteralOdd());
                }
                break;

            case DATE:
            case TIME:
            case TIMESTAMP:
                Calendar calendar = literal.getValueAs(Calendar.class);
                final int year = calendar.get(Calendar.YEAR);
                final int era = calendar.get(Calendar.ERA);
                if (year < 1 || era == GregorianCalendar.BC || year > 9999) {
                    throw newValidationError(
                            literal, RESOURCE.dateLiteralOutOfRange(literal.toString()));
                }
                break;

            case INTERVAL_YEAR:
            case INTERVAL_YEAR_MONTH:
            case INTERVAL_MONTH:
            case INTERVAL_DAY:
            case INTERVAL_DAY_HOUR:
            case INTERVAL_DAY_MINUTE:
            case INTERVAL_DAY_SECOND:
            case INTERVAL_HOUR:
            case INTERVAL_HOUR_MINUTE:
            case INTERVAL_HOUR_SECOND:
            case INTERVAL_MINUTE:
            case INTERVAL_MINUTE_SECOND:
            case INTERVAL_SECOND:
                if (literal instanceof SqlIntervalLiteral) {
                    SqlIntervalLiteral.IntervalValue interval =
                            literal.getValueAs(SqlIntervalLiteral.IntervalValue.class);
                    SqlIntervalQualifier intervalQualifier = interval.getIntervalQualifier();

                    // ensure qualifier is good before attempting to validate literal
                    validateIntervalQualifier(intervalQualifier);
                    String intervalStr = interval.getIntervalLiteral();
                    // throws CalciteContextException if string is invalid
                    int[] values =
                            intervalQualifier.evaluateIntervalLiteral(
                                    intervalStr,
                                    literal.getParserPosition(),
                                    typeFactory.getTypeSystem());
                    Util.discard(values);
                }
                break;
            default:
                // default is to do nothing
        }
    }

    private void validateLiteralAsDouble(SqlLiteral literal) {
        BigDecimal bd = literal.getValueAs(BigDecimal.class);
        double d = bd.doubleValue();
        if (Double.isInfinite(d) || Double.isNaN(d)) {
            // overflow
            throw newValidationError(
                    literal, RESOURCE.numberLiteralOutOfRange(Util.toScientificNotation(bd)));
        }

        // REVIEW jvs 4-Aug-2004:  what about underflow?
    }

    @Override
    public void validateIntervalQualifier(SqlIntervalQualifier qualifier) {
        requireNonNull(qualifier, "qualifier");
        boolean startPrecisionOutOfRange = false;
        boolean fractionalSecondPrecisionOutOfRange = false;
        final RelDataTypeSystem typeSystem = typeFactory.getTypeSystem();

        final int startPrecision = qualifier.getStartPrecision(typeSystem);
        final int fracPrecision = qualifier.getFractionalSecondPrecision(typeSystem);
        final int maxPrecision = typeSystem.getMaxPrecision(qualifier.typeName());
        final int minPrecision = typeSystem.getMinPrecision(qualifier.typeName());
        final int minScale = typeSystem.getMinScale(qualifier.typeName());
        final int maxScale = typeSystem.getMaxScale(qualifier.typeName());
        if (startPrecision < minPrecision || startPrecision > maxPrecision) {
            startPrecisionOutOfRange = true;
        } else {
            if (fracPrecision < minScale || fracPrecision > maxScale) {
                fractionalSecondPrecisionOutOfRange = true;
            }
        }

        if (startPrecisionOutOfRange) {
            throw newValidationError(
                    qualifier,
                    RESOURCE.intervalStartPrecisionOutOfRange(
                            startPrecision, "INTERVAL " + qualifier));
        } else if (fractionalSecondPrecisionOutOfRange) {
            throw newValidationError(
                    qualifier,
                    RESOURCE.intervalFractionalSecondPrecisionOutOfRange(
                            fracPrecision, "INTERVAL " + qualifier));
        }
    }

    @Override
    public TimeFrame validateTimeFrame(SqlIntervalQualifier qualifier) {
        if (qualifier.timeFrameName == null) {
            final TimeFrame timeFrame = timeFrameSet.get(qualifier.getUnit());
            return requireNonNull(timeFrame, () -> "time frame for " + qualifier.getUnit());
        }
        final TimeFrame timeFrame = timeFrameSet.getOpt(qualifier.timeFrameName);
        if (timeFrame != null) {
            return timeFrame;
        }
        throw newValidationError(qualifier, RESOURCE.invalidTimeFrame(qualifier.timeFrameName));
    }

    /**
     * Validates the FROM clause of a query, or (recursively) a child node of the FROM clause: AS,
     * OVER, JOIN, VALUES, or sub-query.
     *
     * @param node Node in FROM clause, typically a table or derived table
     * @param targetRowType Desired row type of this expression, or {@link #unknownType} if not
     *     fussy. Must not be null.
     * @param scope Scope
     */
    protected void validateFrom(SqlNode node, RelDataType targetRowType, SqlValidatorScope scope) {
        requireNonNull(scope, "scope");
        requireNonNull(targetRowType, "targetRowType");
        switch (node.getKind()) {
            case AS:
            case TABLE_REF:
                validateFrom(((SqlCall) node).operand(0), targetRowType, scope);
                break;
            case VALUES:
                validateValues((SqlCall) node, targetRowType, scope);
                break;
            case JOIN:
                validateJoin((SqlJoin) node, scope);
                break;
            case OVER:
                validateOver((SqlCall) node, scope);
                break;
            case UNNEST:
                validateUnnest((SqlCall) node, scope, targetRowType);
                break;
            case COLLECTION_TABLE:
                validateTableFunction((SqlCall) node, scope, targetRowType);
                break;
            default:
                validateQuery(node, scope, targetRowType);
                break;
        }

        // Validate the namespace representation of the node, just in case the
        // validation did not occur implicitly.
        getNamespaceOrThrow(node, scope).validate(targetRowType);
    }

    protected void validateTableFunction(
            SqlCall node, SqlValidatorScope scope, RelDataType targetRowType) {
        // Dig out real call; TABLE() wrapper is just syntactic.
        SqlCall call = node.operand(0);
        if (call.getOperator() instanceof SqlTableFunction) {
            SqlTableFunction tableFunction = (SqlTableFunction) call.getOperator();
            boolean visitedRowSemanticsTable = false;
            for (int idx = 0; idx < call.operandCount(); idx++) {
                TableCharacteristic tableCharacteristic = tableFunction.tableCharacteristic(idx);
                if (tableCharacteristic != null) {
                    // Skip validate if current input table has set semantics
                    if (tableCharacteristic.semantics == TableCharacteristic.Semantics.SET) {
                        continue;
                    }
                    // A table function at most has one input table with row semantics
                    if (visitedRowSemanticsTable) {
                        throw newValidationError(
                                call,
                                RESOURCE.multipleRowSemanticsTables(call.getOperator().getName()));
                    }
                    visitedRowSemanticsTable = true;
                }
                // If table function defines the parameter is not table parameter, or is an input
                // table
                // parameter with row semantics, then it should not be with PARTITION BY OR ORDER
                // BY.
                SqlNode currentNode = call.operand(idx);
                if (currentNode instanceof SqlCall) {
                    SqlOperator op = ((SqlCall) currentNode).getOperator();
                    if (op == SqlStdOperatorTable.ARGUMENT_ASSIGNMENT) {
                        // Dig out the underlying operand
                        SqlNode realNode = ((SqlBasicCall) currentNode).operand(0);
                        if (realNode instanceof SqlCall) {
                            currentNode = realNode;
                            op = ((SqlCall) realNode).getOperator();
                        }
                    }
                    if (op == SqlStdOperatorTable.SET_SEMANTICS_TABLE) {
                        throwInvalidRowSemanticsTable(call, idx, (SqlCall) currentNode);
                    }
                }
            }
        }
        validateQuery(node, scope, targetRowType);
    }

    private void throwInvalidRowSemanticsTable(SqlCall call, int idx, SqlCall table) {
        SqlNodeList partitionList = table.operand(1);
        if (!partitionList.isEmpty()) {
            throw newValidationError(
                    call, RESOURCE.invalidPartitionKeys(idx, call.getOperator().getName()));
        }
        SqlNodeList orderList = table.operand(2);
        if (!orderList.isEmpty()) {
            throw newValidationError(
                    call, RESOURCE.invalidOrderBy(idx, call.getOperator().getName()));
        }
    }

    protected void validateOver(SqlCall call, SqlValidatorScope scope) {
        throw new AssertionError("OVER unexpected in this context");
    }

    protected void validateUnnest(
            SqlCall call, SqlValidatorScope scope, RelDataType targetRowType) {
        for (int i = 0; i < call.operandCount(); i++) {
            SqlNode expandedItem = expand(call.operand(i), scope);
            call.setOperand(i, expandedItem);
        }
        validateQuery(call, scope, targetRowType);
    }

    private void checkRollUpInUsing(
            SqlIdentifier identifier, SqlNode leftOrRight, SqlValidatorScope scope) {
        SqlValidatorNamespace namespace = getNamespace(leftOrRight, scope);
        if (namespace != null) {
            SqlValidatorTable sqlValidatorTable = namespace.getTable();
            if (sqlValidatorTable != null) {
                Table table = sqlValidatorTable.table();
                String column = Util.last(identifier.names);

                if (table.isRolledUp(column)) {
                    throw newValidationError(
                            identifier, RESOURCE.rolledUpNotAllowed(column, "USING"));
                }
            }
        }
    }

    /**
     * Get the number of scopes referenced by the specified node; the node represents a computation
     * that will be converted to a Rel node eventually.
     */
    private int getScopeCount(@Nullable SqlValidatorScope scope) {
        if (scope == null) {
            // Not all nodes have an associated scope; count these as "1".
            // For example, a VALUES node.
            return 1;
        } else if (scope instanceof JoinScope) {
            JoinScope join = (JoinScope) scope;
            return join.children.size();
        } else if (scope instanceof WithScope) {
            return getScopeCount(((WithScope) scope).getParent());
        }
        // We don't need to handle arbitrary scopes here, because the argument scope
        // is always from the left side of a join, and the SQL syntax constrains the
        // kinds of subqueries that can appear in the left side of a join.
        return 1;
    }

    protected void validateJoin(SqlJoin join, SqlValidatorScope scope) {
        final SqlNode left = join.getLeft();
        final SqlNode right = join.getRight();
        final boolean natural = join.isNatural();
        final JoinType joinType = join.getJoinType();
        final JoinConditionType conditionType = join.getConditionType();
        final SqlValidatorScope joinScope = getScopeOrThrow(join); // getJoinScope?
        validateFrom(left, unknownType, joinScope);
        validateFrom(right, unknownType, joinScope);

        // Validate condition.
        switch (conditionType) {
            case NONE:
                checkArgument(join.getCondition() == null);
                break;
            case ON:
                final SqlNode condition = expand(getCondition(join), joinScope);
                join.setOperand(5, condition);
                validateWhereOrOn(joinScope, condition, "ON");
                checkRollUp(null, join, condition, joinScope, "ON");
                break;
            case USING:
                @SuppressWarnings({"rawtypes", "unchecked"})
                List<SqlIdentifier> list = (List) getCondition(join);

                // Parser ensures that using clause is not empty.
                checkArgument(!list.isEmpty(), "Empty USING clause");
                for (SqlIdentifier id : list) {
                    validateCommonJoinColumn(id, left, right, scope, natural);
                }
                break;
            default:
                throw Util.unexpected(conditionType);
        }

        // Validate NATURAL.
        if (natural) {
            if (join.getCondition() != null) {
                throw newValidationError(getCondition(join), RESOURCE.naturalDisallowsOnOrUsing());
            }

            // Join on fields that occur on each side.
            // Check compatibility of the chosen columns.
            for (String name : deriveNaturalJoinColumnList(join)) {
                final SqlIdentifier id =
                        new SqlIdentifier(name, join.isNaturalNode().getParserPosition());
                validateCommonJoinColumn(id, left, right, scope, natural);
            }
        }

        // UNNEST on the right side is only meaningful with INNER, LEFT, CROSS, or COMMA.
        if (isUnnestNode(right)) {
            switch (joinType) {
                case INNER:
                case LEFT:
                case CROSS:
                case COMMA:
                    break;
                default:
                    throw newValidationError(
                            join.getJoinTypeNode(),
                            RESOURCE.unnestInvalidJoinType(joinType.name()));
            }
        }

        // Which join types require/allow a ON/USING condition, or allow
        // a NATURAL keyword?
        switch (joinType) {
            case LEFT_ANTI_JOIN:
            case LEFT_SEMI_JOIN:
                if (!this.config.conformance().isLiberal()) {
                    throw newValidationError(
                            join.getJoinTypeNode(),
                            RESOURCE.dialectDoesNotSupportFeature(joinType.name()));
                }
            // fall through
            case INNER:
            case LEFT:
            case RIGHT:
            case FULL:
                if ((join.getCondition() == null) && !natural) {
                    throw newValidationError(join, RESOURCE.joinRequiresCondition());
                }
                break;
            case COMMA:
            case CROSS:
                if (join.getCondition() != null) {
                    throw newValidationError(
                            join.getConditionTypeNode(), RESOURCE.crossJoinDisallowsCondition());
                }
                if (natural) {
                    throw newValidationError(
                            join.getConditionTypeNode(), RESOURCE.crossJoinDisallowsCondition());
                }
                break;
            case LEFT_ASOF:
            case ASOF:
                {
                    // In addition to the standard join checks, the ASOF join requires the
                    // ON conditions to be a conjunction of simple equalities from both relations.
                    SqlAsofJoin asof = (SqlAsofJoin) join;
                    SqlNode matchCondition = getMatchCondition(asof);
                    matchCondition = expand(matchCondition, joinScope);
                    join.setOperand(6, matchCondition);
                    validateWhereOrOn(joinScope, matchCondition, "MATCH_CONDITION");
                    SqlNode condition = join.getCondition();
                    if (condition == null) {
                        throw newValidationError(join, RESOURCE.joinRequiresCondition());
                    }
                    ConjunctionOfEqualities conj = new ConjunctionOfEqualities();
                    condition.accept(conj);
                    if (conj.illegal) {
                        throw newValidationError(
                                condition, RESOURCE.asofConditionMustBeComparison());
                    }

                    int leftScopeCount = getScopeCount(scopes.get(left));
                    CompareFromBothSides validateCompare =
                            new CompareFromBothSides(
                                    joinScope,
                                    leftScopeCount,
                                    catalogReader,
                                    RESOURCE.asofConditionMustBeComparison());
                    condition.accept(validateCompare);

                    // It also requires the MATCH condition to be a comparison.
                    if (!(matchCondition instanceof SqlCall)) {
                        throw newValidationError(
                                matchCondition, RESOURCE.asofMatchMustBeComparison());
                    }
                    SqlCall matchCall = (SqlCall) matchCondition;
                    SqlOperator operator = matchCall.getOperator();
                    if (!SqlKind.ORDER_COMPARISON.contains(operator.kind)) {
                        throw newValidationError(
                                matchCondition, RESOURCE.asofMatchMustBeComparison());
                    }

                    // Change the exception in validateCompare when we validate the match condition
                    validateCompare =
                            new CompareFromBothSides(
                                    joinScope,
                                    leftScopeCount,
                                    catalogReader,
                                    RESOURCE.asofMatchMustBeComparison());
                    matchCondition.accept(validateCompare);
                    break;
                }
            default:
                throw Util.unexpected(joinType);
        }
    }

    /** Returns whether {@code node} is (or wraps, via AS or LATERAL) an {@code UNNEST} call. */
    private static boolean isUnnestNode(SqlNode node) {
        switch (node.getKind()) {
            case UNNEST:
                return true;
            case AS:
            case LATERAL:
                return isUnnestNode(((SqlCall) node).operand(0));
            default:
                return false;
        }
    }

    /**
     * Shuttle which determines whether all SqlCalls that are comparisons are comparing columns from
     * both namespaces. The shuttle will throw an exception if that happens. If it returns all
     * SqlCalls have the expected shape.
     */
    private class CompareFromBothSides extends SqlShuttle {
        final SqlValidatorScope scope;
        // Number of children scopes on the left side of the join.
        // Used to determine whether an identifier is from the left input or the right input.
        final int leftScopeCount;
        final SqlValidatorCatalogReader catalogReader;
        final Resources.ExInst<SqlValidatorException> exception;

        private CompareFromBothSides(
                SqlValidatorScope scope,
                int leftScopeCount,
                SqlValidatorCatalogReader catalogReader,
                Resources.ExInst<SqlValidatorException> exception) {
            this.scope = scope;
            this.catalogReader = catalogReader;
            this.exception = exception;
            this.leftScopeCount = leftScopeCount;
        }

        @Override
        public @Nullable SqlNode visit(final SqlCall call) {
            SqlKind kind = call.getKind();
            if (SqlKind.COMPARISON.contains(kind)) {
                assert call.getOperandList().size() == 2;

                boolean leftFound = false;
                boolean rightFound = false;
                // The two sides of the comparison must be from different tables
                for (SqlNode operand : call.getOperandList()) {
                    if (operand instanceof SqlBasicCall) {
                        SqlBasicCall basicCall = (SqlBasicCall) operand;
                        if (basicCall.getKind() == SqlKind.CAST) {
                            // Allow casts applied to identifiers
                            operand = basicCall.operand(0);
                        }
                    }
                    if (!(operand instanceof SqlIdentifier)) {
                        throw newValidationError(call, this.exception);
                    }
                    // We know that all identifiers have been expanded by the caller,
                    // so they have the shape namespace.field
                    SqlIdentifier id = (SqlIdentifier) operand;
                    final SqlNameMatcher nameMatcher = catalogReader.nameMatcher();
                    final SqlValidatorScope.ResolvedImpl resolved =
                            new SqlValidatorScope.ResolvedImpl();
                    // Lookup just the first component of the name
                    scope.resolve(
                            id.names.subList(0, id.names.size() - 1), nameMatcher, false, resolved);
                    SqlValidatorScope.Resolve resolve = resolved.only();
                    int index = resolve.path.steps().get(0).i;
                    if (index < leftScopeCount) {
                        leftFound = true;
                    } else {
                        rightFound = true;
                    }
                }
                if (!leftFound || !rightFound) {
                    // The comparison does not look at both tables
                    throw newValidationError(call, this.exception);
                }
            }
            return super.visit(call);
        }
    }

    /**
     * Shuttle which determines whether an expression is a simple conjunction of equalities. Each
     * equality may involve a cast
     */
    private static class ConjunctionOfEqualities extends SqlShuttle {
        boolean illegal = false;

        // Check an AND node. Children can be AND nodes or EQUAL nodes.
        void checkAnd(SqlCall call) {
            // This doesn't seem to use the visitor pattern,
            // because we recurse explicitly on the tree structure.
            // The visitor is useful to make sure no other kinds of operations
            // appear in the expression tree.
            List<SqlNode> operands = call.getOperandList();
            for (SqlNode operand : operands) {
                if (operand.getKind() == SqlKind.AND) {
                    this.checkAnd((SqlCall) operand);
                    return;
                }
                if (operand.getKind() != SqlKind.EQUALS) {
                    illegal = true;
                }
            }
        }

        @Override
        public @Nullable SqlNode visit(final SqlCall call) {
            SqlKind kind = call.getKind();
            if (kind != SqlKind.AND && kind != SqlKind.EQUALS && kind != SqlKind.CAST) {
                illegal = true;
                return null;
            }
            if (kind == SqlKind.AND) {
                this.checkAnd(call);
            }
            if (kind == SqlKind.CAST) {
                // Cast must be applied directly to a column
                SqlNode operand = call.operand(0);
                if (!(operand instanceof SqlIdentifier)) {
                    illegal = true;
                    return null;
                }
            }
            return super.visit(call);
        }
    }

    /**
     * Throws an error if there is an aggregate or windowed aggregate in the given clause.
     *
     * @param aggFinder Finder for the particular kind(s) of aggregate function
     * @param node Parse tree
     * @param clause Name of clause: "WHERE", "GROUP BY", "ON"
     */
    private void validateNoAggs(AggFinder aggFinder, SqlNode node, String clause) {
        final SqlCall agg = aggFinder.findAgg(node);
        if (agg == null) {
            return;
        }
        final SqlOperator op = agg.getOperator();
        if (op == SqlStdOperatorTable.OVER) {
            throw newValidationError(agg, RESOURCE.windowedAggregateIllegalInClause(clause));
        } else if (op.isGroup() || op.isGroupAuxiliary()) {
            throw newValidationError(
                    agg, RESOURCE.groupFunctionMustAppearInGroupByClause(op.getName()));
        } else {
            throw newValidationError(agg, RESOURCE.aggregateIllegalInClause(clause));
        }
    }

    /** Validates a column in a USING clause, or an inferred join key in a NATURAL join. */
    private void validateCommonJoinColumn(
            SqlIdentifier id,
            SqlNode left,
            SqlNode right,
            SqlValidatorScope scope,
            boolean natural) {
        if (id.names.size() != 1) {
            throw newValidationError(id, RESOURCE.columnNotFound(id.toString()));
        }

        final RelDataType leftColType =
                natural
                        ? checkAndDeriveDataType(id, left)
                        : validateCommonInputJoinColumn(id, left, scope, natural);
        final RelDataType rightColType = validateCommonInputJoinColumn(id, right, scope, natural);
        if (!SqlTypeUtil.isComparable(leftColType, rightColType)) {
            throw newValidationError(
                    id,
                    RESOURCE.naturalOrUsingColumnNotCompatible(
                            id.getSimple(), leftColType.toString(), rightColType.toString()));
        }
    }

    private RelDataType checkAndDeriveDataType(SqlIdentifier id, SqlNode node) {
        checkArgument(id.names.size() == 1);
        String name = id.names.get(0);
        SqlNameMatcher nameMatcher = getCatalogReader().nameMatcher();
        RelDataType rowType = getNamespaceOrThrow(node).getRowType();
        final RelDataTypeField field =
                requireNonNull(
                        nameMatcher.field(rowType, name),
                        () -> "unable to find left field " + name + " in " + rowType);
        return field.getType();
    }

    /**
     * Validates a column in a USING clause, or an inferred join key in a NATURAL join, in the left
     * or right input to the join.
     */
    private RelDataType validateCommonInputJoinColumn(
            SqlIdentifier id, SqlNode leftOrRight, SqlValidatorScope scope, boolean natural) {
        checkArgument(id.names.size() == 1);
        final String name = id.names.get(0);
        final SqlValidatorNamespace namespace = getNamespaceOrThrow(leftOrRight);
        final RelDataType rowType = namespace.getRowType();
        final SqlNameMatcher nameMatcher = catalogReader.nameMatcher();
        final RelDataTypeField field = nameMatcher.field(rowType, name);
        if (field == null) {
            throw newValidationError(id, RESOURCE.columnNotFound(name));
        }
        Collection<RelDataType> rowTypes;
        if (!natural && rowType instanceof RelCrossType) {
            final RelCrossType crossType = (RelCrossType) rowType;
            rowTypes = new ArrayList<>(crossType.getTypes());
        } else {
            rowTypes = Collections.singleton(rowType);
        }
        for (RelDataType rowType0 : rowTypes) {
            if (nameMatcher.frequency(rowType0.getFieldNames(), name) > 1) {
                throw newValidationError(id, RESOURCE.columnInUsingNotUnique(name));
            }
        }
        checkRollUpInUsing(id, leftOrRight, scope);
        return field.getType();
    }

    /**
     * Validates a SELECT statement.
     *
     * @param select Select statement
     * @param targetRowType Desired row type, must not be null, may be the data type 'unknown'.
     */
    protected void validateSelect(SqlSelect select, RelDataType targetRowType) {
        requireNonNull(targetRowType, "targetRowType");

        // Namespace is either a select namespace or a wrapper around one.
        final SelectNamespace ns =
                requireNonNull(
                        getNamespaceOrThrow(select).unwrap(SelectNamespace.class),
                        () -> "SelectNamespace for " + select);

        // Its rowtype is null, meaning it hasn't been validated yet.
        // This is important, because we need to take the targetRowType into
        // account.
        assert ns.rowType == null;

        SqlNode distinctNode = select.getModifierNode(SqlSelectKeyword.DISTINCT);
        if (distinctNode != null) {
            validateFeature(RESOURCE.sQLFeature_E051_01(), distinctNode.getParserPosition());
        }

        final SqlNodeList selectItems = SqlNonNullableAccessors.getSelectList(select);
        RelDataType fromType = unknownType;
        if (selectItems.size() == 1) {
            final SqlNode selectItem = selectItems.get(0);
            if (selectItem instanceof SqlIdentifier) {
                SqlIdentifier id = (SqlIdentifier) selectItem;
                if (id.isStar() && (id.names.size() == 1)) {
                    // Special case: for INSERT ... VALUES(?,?), the SQL
                    // standard says we're supposed to propagate the target
                    // types down.  So iff the select list is an unqualified
                    // star (as it will be after an INSERT ... VALUES has been
                    // expanded), then propagate.
                    fromType = targetRowType;
                }
            }
        }

        // Make sure that items in FROM clause have distinct aliases.
        final SelectScope fromScope = (SelectScope) getFromScope(select);
        List<@Nullable String> names = fromScope.getChildNames();
        if (!catalogReader.nameMatcher().isCaseSensitive()) {
            //noinspection RedundantTypeArguments
            names =
                    names.stream()
                            .<@Nullable String>map(
                                    s -> s == null ? null : s.toUpperCase(Locale.ROOT))
                            .collect(Collectors.<@Nullable String>toList());
        }
        final int duplicateAliasOrdinal = Util.firstDuplicate(names);
        if (duplicateAliasOrdinal >= 0) {
            final ScopeChild child = fromScope.children.get(duplicateAliasOrdinal);
            throw newValidationError(
                    requireNonNull(
                            child.namespace.getEnclosingNode(),
                            () -> "enclosingNode of namespace of " + child.name),
                    RESOURCE.fromAliasDuplicate(child.name));
        }

        final SqlNode from = select.getFrom();
        if (from == null) {
            if (this.config.conformance().isFromRequired()) {
                throw newValidationError(select, RESOURCE.selectMissingFrom());
            }
        } else {
            validateFrom(from, fromType, fromScope);
        }

        validateWhereClause(select);
        validateGroupClause(select);
        validateWindowClause(select);
        validateQualifyClause(select);
        handleOffsetFetch(select.getOffset(), select.getFetch());
        validateOffsetFetchExpression(select.getOffset(), "OFFSET");
        validateOffsetFetchExpression(select.getFetch(), "FETCH");

        // Validate the SELECT clause late, because a select item might
        // depend on the GROUP BY list, or the window function might reference
        // window name in the WINDOW clause etc.
        final RelDataType rowType = validateSelectList(selectItems, select, targetRowType);
        if (select.isDistinct() && !select.isDistinctOn()) {
            SqlValidatorUtil.validateGeographyHashKey(
                    this,
                    requireNonNull(select.getModifierNode(SqlSelectKeyword.DISTINCT)),
                    rowType,
                    "DISTINCT");
        }
        ns.setType(rowType);
        validateHavingClause(select);

        validateMustFilterRequirements(select, ns);

        // Validate ORDER BY after we have set ns.rowType because in some
        // dialects you can refer to columns of the select list, e.g.
        // "SELECT empno AS x FROM emp ORDER BY x"
        validateOrderList(select);
        validateDistinctOnClause(select);

        if (shouldCheckForRollUp(from)) {
            checkRollUpInSelectList(select);
            checkRollUp(null, select, select.getWhere(), getWhereScope(select));
            checkRollUp(null, select, select.getHaving(), getHavingScope(select));
            checkRollUpInWindowDecl(select);
            checkRollUpInGroupBy(select);
            checkRollUpInOrderBy(select);
        }
    }

    /**
     * For each identifier in an expression, resolves it to a qualified name and calls the provided
     * action.
     */
    private static void forEachQualified(
            SqlNode node, SqlValidatorScope scope, Consumer<SqlQualified> consumer) {
        node.accept(
                new SqlBasicVisitor<@Nullable Void>() {
                    @Override
                    public @Nullable Void visit(SqlCall call) {
                        // Do not descend into sub-queries, whose identifiers belong to their
                        // own scope; the outer scope cannot resolve them
                        if (call.getKind().belongsTo(SqlKind.QUERY)) {
                            return null;
                        }
                        return super.visit(call);
                    }

                    @Override
                    public @Nullable Void visit(SqlIdentifier id) {
                        final SqlQualified qualified = scope.fullyQualify(id);
                        consumer.accept(qualified);
                        return null;
                    }
                });
    }

    /**
     * Returns the must-filter requirement of the input of the pipe operator whose surrogate's
     * namespace is {@code ns}; null if it is not such a namespace.
     */
    private @Nullable FilterRequirement pipeInputRequirement(SelectNamespace ns) {
        // A surrogate is registered with its pipe operator as enclosing node.
        final SqlNode node = ns.getEnclosingNode();
        if (!(node instanceof SqlPipeCall)) {
            return null;
        }
        return getNamespaceOrThrow(((SqlPipeCall) node).getQuery()).getFilterRequirement();
    }

    private static void toQualifieds(
            ImmutableBitSet fields,
            Set<SqlQualified> qualifiedSet,
            SelectScope fromScope,
            ScopeChild child,
            List<String> fieldNames) {
        fields.forEachInt(
                i ->
                        qualifiedSet.add(
                                SqlQualified.create(
                                        fromScope,
                                        1,
                                        child.namespace,
                                        new SqlIdentifier(
                                                ImmutableList.of(child.name, fieldNames.get(i)),
                                                SqlParserPos.ZERO))));
    }

    private void checkRollUpInSelectList(SqlSelect select) {
        SqlValidatorScope scope = getSelectScope(select);
        final SelectScope selectScope = getRawSelectScopeNonNull(select);
        for (SqlNode item : SqlNonNullableAccessors.getSelectList(select)) {
            if (SqlValidatorUtil.isMeasure(item)) {
                continue;
            }
            // Expand a common column of a NATURAL/USING join into qualified
            // references so that roll-up checks see the underlying columns.
            SqlNode expandedItem = expandCommonColumn(select, item, selectScope);
            if (expandedItem instanceof SqlCall
                    && ((SqlCall) expandedItem).getOperator() instanceof SqlAsOperator) {
                expandedItem = ((SqlCall) expandedItem).operand(0);
            }
            checkRollUp(null, select, expandedItem, scope);
        }
    }

    private void checkRollUpInGroupBy(SqlSelect select) {
        SqlNodeList group = select.getGroup();
        if (group != null) {
            for (SqlNode node : group) {
                checkRollUp(null, select, node, getGroupScope(select), "GROUP BY");
            }
        }
    }

    private void checkRollUpInOrderBy(SqlSelect select) {
        SqlNodeList orderList = select.getOrderList();
        if (orderList != null) {
            for (SqlNode node : orderList) {
                checkRollUp(null, select, node, getOrderScope(select), "ORDER BY");
            }
        }
    }

    private void checkRollUpInWindow(@Nullable SqlWindow window, SqlValidatorScope scope) {
        if (window != null) {
            for (SqlNode node : window.getPartitionList()) {
                checkRollUp(null, window, node, scope, "PARTITION BY");
            }

            for (SqlNode node : window.getOrderList()) {
                checkRollUp(null, window, node, scope, "ORDER BY");
            }
        }
    }

    private void checkRollUpInWindowDecl(SqlSelect select) {
        for (SqlNode decl : select.getWindowList()) {
            checkRollUpInWindow((SqlWindow) decl, getSelectScope(select));
        }
    }

    /**
     * If the {@code node} is a DOT call, returns its first operand. Recurse, if the first operand
     * is another DOT call.
     *
     * <p>In other words, it converts {@code a DOT b DOT c} to {@code a}.
     *
     * @param node The node to strip DOT
     * @return the DOT's first operand
     */
    private static SqlNode stripDot(SqlNode node) {
        SqlNode res = node;
        while (res.getKind() == SqlKind.DOT) {
            res = requireNonNull(((SqlCall) res).operand(0), "operand");
        }
        return res;
    }

    protected void checkRollUp(
            @Nullable SqlNode grandParent,
            @Nullable SqlNode parent,
            @Nullable SqlNode current,
            SqlValidatorScope scope,
            @Nullable String contextClause) {
        current = stripAs(current);
        if (current instanceof SqlCall
                && !(current instanceof SqlSelect)
                && !current.isA(SqlKind.PIPE_QUERY)) {
            // Validate OVER separately
            checkRollUpInWindow(getWindowInOver(current), scope);
            current = stripOver(current);

            SqlNode stripDot = stripDot(current);
            if (stripDot != current) {
                // we stripped the field access. Recurse to this method, the DOT's operand
                // can be another SqlCall, or an SqlIdentifier.
                checkRollUp(grandParent, parent, stripDot, scope, contextClause);
            } else if (stripDot.getKind() == SqlKind.CONVERT
                    || stripDot.getKind() == SqlKind.TRANSLATE
                    || stripDot.getKind() == SqlKind.CONVERT_ORACLE
                    || stripDot.getKind() == SqlKind.ARGUMENT_ASSIGNMENT) {
                // only need to check operand[0] for
                // 1. CONVERT, TRANSLATE or CONVERT_ORACLE
                // 2. for a named argument "value => name"; operand[1] is the parameter name, not a
                // column
                SqlNode child = ((SqlCall) stripDot).getOperandList().get(0);
                checkRollUp(parent, current, child, scope, contextClause);
            } else if (stripDot.getKind() == SqlKind.LAMBDA) {
                // do not need to check lambda
            } else {
                // ----- FLINK MODIFICATION BEGIN -----
                SqlCall call = (SqlCall) stripDot;
                List<? extends @Nullable SqlNode> children =
                        new SqlCallBinding(this, scope, call).operands();
                // ----- FLINK MODIFICATION END -----
                for (SqlNode child : children) {
                    checkRollUp(parent, current, child, scope, contextClause);
                }
            }
        } else if (current instanceof SqlIdentifier) {
            SqlIdentifier id = (SqlIdentifier) current;
            if (!id.isStar() && isRolledUpColumn(id, scope)) {
                if (!isAggregation(requireNonNull(parent, "parent").getKind())
                        || !isRolledUpColumnAllowedInAgg(
                                id, scope, (SqlCall) parent, grandParent)) {
                    String context =
                            contextClause != null ? contextClause : parent.getKind().toString();
                    throw newValidationError(
                            id,
                            RESOURCE.rolledUpNotAllowed(SqlValidatorUtil.alias(id, 0), context));
                }
            }
        }
    }

    private void checkRollUp(
            @Nullable SqlNode grandParent,
            SqlNode parent,
            @Nullable SqlNode current,
            SqlValidatorScope scope) {
        checkRollUp(grandParent, parent, current, scope, null);
    }

    private static @Nullable SqlWindow getWindowInOver(SqlNode over) {
        if (over.getKind() == SqlKind.OVER) {
            SqlNode window = ((SqlCall) over).getOperandList().get(1);
            if (window instanceof SqlWindow) {
                return (SqlWindow) window;
            }
            // SqlIdentifier, gets validated elsewhere
            return null;
        }
        return null;
    }

    private static SqlNode stripOver(SqlNode node) {
        switch (node.getKind()) {
            case OVER:
                return ((SqlCall) node).getOperandList().get(0);
            default:
                return node;
        }
    }

    private @Nullable Pair<String, String> findTableColumnPair(
            SqlIdentifier identifier, SqlValidatorScope scope) {
        final SqlCall call = makeNullaryCall(identifier);
        if (call != null) {
            return null;
        }
        SqlQualified qualified = scope.fullyQualify(identifier);
        List<String> names = qualified.identifier.names;

        if (names.size() < 2) {
            return null;
        }

        return new Pair<>(names.get(names.size() - 2), Util.last(names));
    }

    // Returns true iff the given column is valid inside the given aggCall.
    private boolean isRolledUpColumnAllowedInAgg(
            SqlIdentifier identifier,
            SqlValidatorScope scope,
            SqlCall aggCall,
            @Nullable SqlNode parent) {
        Pair<String, String> pair = findTableColumnPair(identifier, scope);

        if (pair == null) {
            return true;
        }

        String columnName = pair.right;

        Table table = resolveTable(identifier, scope);
        if (table != null) {
            return table.rolledUpColumnValidInsideAgg(
                    columnName, aggCall, parent, catalogReader.getConfig());
        }
        return true;
    }

    private static @Nullable Table resolveTable(SqlIdentifier identifier, SqlValidatorScope scope) {
        SqlQualified fullyQualified = scope.fullyQualify(identifier);
        if (fullyQualified.namespace == null) {
            throw new IllegalArgumentException("namespace must not be null in " + fullyQualified);
        }
        SqlValidatorTable sqlValidatorTable = fullyQualified.namespace.getTable();
        if (sqlValidatorTable != null) {
            return sqlValidatorTable.table();
        }
        return null;
    }

    // Returns true iff the given column is actually rolled up.
    private boolean isRolledUpColumn(SqlIdentifier identifier, SqlValidatorScope scope) {
        Pair<String, String> pair = findTableColumnPair(identifier, scope);

        if (pair == null) {
            return false;
        }

        String columnName = pair.right;

        Table table = resolveTable(identifier, scope);
        if (table != null) {
            return table.isRolledUp(columnName);
        }
        return false;
    }

    private static boolean shouldCheckForRollUp(@Nullable SqlNode from) {
        if (from != null) {
            SqlKind kind = stripAs(from).getKind();
            return kind != SqlKind.VALUES && kind != SqlKind.SELECT;
        }
        return false;
    }

    /**
     * Validates that a query can deliver the modality it promises. Only called on the top-most
     * SELECT or set operator in the tree.
     */
    private void validateModality(SqlNode query) {
        final SqlModality modality = deduceModality(query);
        if (query instanceof SqlSelect) {
            final SqlSelect select = (SqlSelect) query;
            validateModality(select, modality, true);
        } else if (query.getKind() == SqlKind.VALUES) {
            switch (modality) {
                case STREAM:
                    throw newValidationError(query, Static.RESOURCE.cannotStreamValues());
                default:
                    break;
            }
        } else if (query.isA(SqlKind.PIPE_QUERY)) {
            if (query instanceof SqlPipeCall) {
                // A pipeline is a stream if and only if the query it starts from is.
                validateModality(((SqlPipeCall) query).getQuery());
            }
            // The query's own clauses are its surrogate's, so they follow the
            // rules for the clauses of a SELECT on a stream.
            validateModality(
                    ((PipeNamespace) getNamespaceOrThrow(query)).getSurrogateSelect(),
                    modality,
                    true);
        } else if (query.getKind() == SqlKind.WITH) {
            // The modality of WITH clause depends on its body
            // For example:
            // SQL: WITH STREAMTABLE AS (SELECT STREAM * FROM KAFKA.MOCKTABLE) SELECT * FROM
            // STREAMTABLE
            // The modality should be RELATION.
            // SQL: WITH STREAMTABLE AS (SELECT STREAM * FROM KAFKA.MOCKTABLE)
            //      SELECT STREAM * FROM STREAMTABLE
            // The modality should be STREAM.
            validateModality(((SqlWith) query).body);
        } else {
            assert query.isA(SqlKind.SET_QUERY);
            final SqlCall call = (SqlCall) query;
            for (SqlNode operand : call.getOperandList()) {
                if (deduceModality(operand) != modality) {
                    throw newValidationError(
                            operand, Static.RESOURCE.streamSetOpInconsistentInputs());
                }
                validateModality(operand);
            }
        }
    }

    /** Return the intended modality of a SELECT or set-op. */
    private static SqlModality deduceModality(SqlNode query) {
        if (query instanceof SqlSelect) {
            SqlSelect select = (SqlSelect) query;
            return select.getModifierNode(SqlSelectKeyword.STREAM) != null
                    ? SqlModality.STREAM
                    : SqlModality.RELATION;
        } else if (query.getKind() == SqlKind.VALUES || query.getKind() == SqlKind.FROM_QUERY) {
            return SqlModality.RELATION;
        } else if (query instanceof SqlPipeCall) {
            return deduceModality(((SqlPipeCall) query).getQuery());
        } else if (query.getKind() == SqlKind.WITH) {
            return deduceModality(((SqlWith) query).body);
        } else {
            assert query.isA(SqlKind.SET_QUERY);
            final SqlCall call = (SqlCall) query;
            return deduceModality(call.getOperandList().get(0));
        }
    }

    @Override
    public boolean validateModality(SqlSelect select, SqlModality modality, boolean fail) {
        final SelectScope scope = getRawSelectScopeNonNull(select);

        switch (modality) {
            case STREAM:
                if (scope.children.size() == 1) {
                    for (ScopeChild child : scope.children) {
                        if (!child.namespace.supportsModality(modality)) {
                            if (fail) {
                                SqlNode node = SqlNonNullableAccessors.getNode(child);
                                throw newValidationError(
                                        node, Static.RESOURCE.cannotConvertToStream(child.name));
                            } else {
                                return false;
                            }
                        }
                    }
                } else {
                    int supportsModalityCount = 0;
                    for (ScopeChild child : scope.children) {
                        if (child.namespace.supportsModality(modality)) {
                            ++supportsModalityCount;
                        }
                    }

                    if (supportsModalityCount == 0) {
                        if (fail) {
                            String inputs = String.join(", ", scope.getChildNames());
                            throw newValidationError(
                                    select,
                                    Static.RESOURCE.cannotStreamResultsForNonStreamingInputs(
                                            inputs));
                        } else {
                            return false;
                        }
                    }
                }
                break;
            default:
                for (ScopeChild child : scope.children) {
                    if (!child.namespace.supportsModality(modality)) {
                        if (fail) {
                            SqlNode node = SqlNonNullableAccessors.getNode(child);
                            throw newValidationError(
                                    node, Static.RESOURCE.cannotConvertToRelation(child.name));
                        } else {
                            return false;
                        }
                    }
                }
        }

        // Make sure that aggregation is possible.
        final SqlNode aggregateNode = getAggregate(select);
        if (aggregateNode != null) {
            switch (modality) {
                case STREAM:
                    SqlNodeList groupList = select.getGroup();
                    if (groupList == null
                            || !SqlValidatorUtil.containsMonotonic(scope, groupList)) {
                        if (fail) {
                            throw newValidationError(
                                    aggregateNode, Static.RESOURCE.streamMustGroupByMonotonic());
                        } else {
                            return false;
                        }
                    }
                    break;
                default:
                    break;
            }
        }

        // Make sure that ORDER BY is possible.
        final SqlNodeList orderList = select.getOrderList();
        if (orderList != null && !orderList.isEmpty()) {
            switch (modality) {
                case STREAM:
                    if (!hasSortedPrefix(scope, orderList)) {
                        if (fail) {
                            throw newValidationError(
                                    orderList.get(0), Static.RESOURCE.streamMustOrderByMonotonic());
                        } else {
                            return false;
                        }
                    }
                    break;
                default:
                    break;
            }
        }
        return true;
    }

    /** Returns whether the prefix is sorted. */
    private static boolean hasSortedPrefix(SelectScope scope, SqlNodeList orderList) {
        return isSortCompatible(scope, orderList.get(0), false);
    }

    private static boolean isSortCompatible(SelectScope scope, SqlNode node, boolean descending) {
        switch (node.getKind()) {
            case DESCENDING:
                return isSortCompatible(scope, ((SqlCall) node).getOperandList().get(0), true);
            default:
                break;
        }
        final SqlMonotonicity monotonicity = scope.getMonotonicity(node);
        switch (monotonicity) {
            case INCREASING:
            case STRICTLY_INCREASING:
                return !descending;
            case DECREASING:
            case STRICTLY_DECREASING:
                return descending;
            default:
                return false;
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    protected void validateWindowClause(SqlSelect select) {
        final SqlNodeList windowList = select.getWindowList();
        if (windowList.isEmpty()) {
            return;
        }

        final SelectScope windowScope = (SelectScope) getFromScope(select);

        // 1. ensure window names are simple
        // 2. ensure they are unique within this scope
        for (SqlWindow window : (List<SqlWindow>) (List) windowList) {
            SqlIdentifier declName =
                    requireNonNull(
                            window.getDeclName(), () -> "window.getDeclName() for " + window);
            if (!declName.isSimple()) {
                throw newValidationError(declName, RESOURCE.windowNameMustBeSimple());
            }

            if (windowScope.existingWindowName(declName.toString())) {
                throw newValidationError(declName, RESOURCE.duplicateWindowName());
            } else {
                windowScope.addWindowName(declName.toString());
            }
        }

        // 7.10 rule 2
        // Check for pairs of windows which are equivalent.
        for (int i = 0; i < windowList.size(); i++) {
            SqlNode window1 = windowList.get(i);
            for (int j = i + 1; j < windowList.size(); j++) {
                SqlNode window2 = windowList.get(j);
                if (window1.equalsDeep(window2, Litmus.IGNORE)) {
                    throw newValidationError(window2, RESOURCE.dupWindowSpec());
                }
            }
        }

        for (SqlWindow window : (List<SqlWindow>) (List) windowList) {
            final SqlNodeList expandedOrderList =
                    (SqlNodeList) expand(window.getOrderList(), windowScope);
            window.setOrderList(expandedOrderList);
            expandedOrderList.validate(this, windowScope);

            final SqlNodeList expandedPartitionList =
                    (SqlNodeList) expand(window.getPartitionList(), windowScope);
            window.setPartitionList(expandedPartitionList);
            expandedPartitionList.validate(this, windowScope);
        }

        // Hand off to validate window spec components
        windowList.validate(this, windowScope);
    }

    protected void validateQualifyClause(SqlSelect select) {
        SqlNode qualifyNode = select.getQualify();
        if (qualifyNode == null) {
            return;
        }

        SqlValidatorScope qualifyScope = getSelectScope(select);

        qualifyNode = extendedExpand(qualifyNode, qualifyScope, select, Clause.QUALIFY);
        select.setQualify(qualifyNode);

        inferUnknownTypes(booleanType, qualifyScope, qualifyNode);

        qualifyNode.validate(this, qualifyScope);
        validateSubQueriesFilterRequirement(qualifyNode);

        final RelDataType type = deriveType(qualifyScope, qualifyNode);
        if (!SqlTypeUtil.inBooleanFamily(type)) {
            throw newValidationError(qualifyNode, RESOURCE.condMustBeBoolean("QUALIFY"));
        }

        boolean qualifyContainsWindowFunction = overFinder.findAgg(qualifyNode) != null;
        if (!qualifyContainsWindowFunction) {
            throw newValidationError(
                    qualifyNode,
                    RESOURCE.qualifyExpressionMustContainWindowFunction(qualifyNode.toString()));
        }
    }

    protected void validateDistinctOnClause(SqlSelect select) {
        SqlNodeList distinctOn = select.getDistinctOn();
        if (distinctOn == null || distinctOn.isEmpty()) {
            return;
        }

        if (!config.conformance().isDistinctOnAllowed()) {
            throw newValidationError(select, RESOURCE.distinctOnNotAllowed());
        }

        SqlNodeList orderList = select.getOrderList();
        if (orderList == null || orderList.isEmpty()) {
            throw newValidationError(select, RESOURCE.distinctOnRequiresOrderBy());
        }

        if (orderList.size() < distinctOn.size()) {
            throw newValidationError(
                    orderList.get(orderList.size() - 1), RESOURCE.distinctOnOrderByMismatch());
        }

        final SqlValidatorScope orderScope = getOrderScope(select);
        for (int i = 0; i < distinctOn.size(); i++) {
            SqlNode distinctOnExpr = expand(distinctOn.get(i), orderScope);
            SqlNode orderItem = orderList.get(i);
            SqlNode orderExpr = stripOrderByModifiers(orderItem);
            orderExpr = expand(orderExpr, orderScope);
            if (!SqlNode.equalDeep(distinctOnExpr, orderExpr, Litmus.IGNORE)) {
                throw newValidationError(orderItem, RESOURCE.distinctOnOrderByMismatch());
            }
        }
    }

    /** Strips ASC, DESC, NULLS FIRST, NULLS LAST from an ORDER BY item. */
    private static SqlNode stripOrderByModifiers(SqlNode orderExpr) {
        while (orderExpr instanceof SqlCall) {
            SqlCall call = (SqlCall) orderExpr;
            SqlKind kind = call.getKind();
            if (kind == SqlKind.DESCENDING
                    || kind == SqlKind.NULLS_FIRST
                    || kind == SqlKind.NULLS_LAST) {
                orderExpr = call.operand(0);
            } else {
                break;
            }
        }
        return orderExpr;
    }

    protected void validateMustFilterRequirements(SqlSelect select, SelectNamespace ns) {
        ns.filterRequirement = FilterRequirement.EMPTY;
        // The input's tables in a surrogate's scope report the requirements they
        // started with; the input's own requirement says what remains.
        final FilterRequirement inputRequirement = pipeInputRequirement(ns);
        if (select.getFrom() != null) {
            final SelectScope fromScope = (SelectScope) getFromScope(select);
            // Requirements of each table instance read by this query, in terms of
            // the columns of the FROM items through which they are read
            final List<PendingFilterGroup> groups = new ArrayList<>();
            if (inputRequirement == null) {
                for (ScopeChild child : fromScope.children) {
                    final List<String> fieldNames = child.namespace.getRowType().getFieldNames();
                    for (FilterRequirement.Group childGroup :
                            child.namespace.getFilterRequirement().groups) {
                        final PendingFilterGroup group =
                                new PendingFilterGroup(childGroup.remnantFilterFields);
                        toQualifieds(
                                childGroup.filterFields,
                                group.qualifieds,
                                fromScope,
                                child,
                                fieldNames);
                        toQualifieds(
                                childGroup.bypassFields,
                                group.bypassQualifieds,
                                fromScope,
                                child,
                                fieldNames);
                        groups.add(group);
                    }
                }
            } else {
                // Each group of the input's requirement belongs to one table instance.
                // The children's columns are the input's columns, in order (see
                // PipeNamespace#outChildren), so each child's fields start at offset.
                for (FilterRequirement.Group inputGroup : inputRequirement.groups) {
                    final PendingFilterGroup group =
                            new PendingFilterGroup(inputGroup.remnantFilterFields);
                    int offset = 0;
                    for (ScopeChild child : fromScope.children) {
                        final List<String> fieldNames =
                                child.namespace.getRowType().getFieldNames();
                        final int end = offset + fieldNames.size();
                        toQualifieds(
                                inputGroup.filterFields.get(offset, end).shift(-offset),
                                group.qualifieds,
                                fromScope,
                                child,
                                fieldNames);
                        toQualifieds(
                                inputGroup.bypassFields.get(offset, end).shift(-offset),
                                group.bypassQualifieds,
                                fromScope,
                                child,
                                fieldNames);
                        offset = end;
                    }
                    groups.add(group);
                }
            }
            if (!groups.isEmpty()) {
                // A filter on a must-filter field satisfies it. A filter on a bypass
                // field defuses all the requirements of the table instance it belongs
                // to, but not those of other table instances, even if they are read
                // through the same FROM item.
                final Consumer<SqlQualified> filter =
                        qualified -> {
                            groups.forEach(group -> group.qualifieds.remove(qualified));
                            groups.removeIf(group -> group.bypassQualifieds.contains(qualified));
                        };
                if (select.getWhere() != null) {
                    forEachQualified(select.getWhere(), getWhereScope(select), filter);
                }
                if (select.getHaving() != null) {
                    forEachQualified(select.getHaving(), getHavingScope(select), filter);
                }

                final List<SqlNode> expandedSelectItems =
                        requireNonNull(fromScope.getExpandedSelectList(), "expandedSelectList");
                final List<@Nullable SqlQualified> selectQualifieds =
                        Util.transform(
                                expandedSelectItems,
                                selectItem -> {
                                    selectItem = stripAs(selectItem);
                                    return selectItem instanceof SqlIdentifier
                                            ? fromScope.fullyQualify((SqlIdentifier) selectItem)
                                            : null;
                                });
                final List<FilterRequirement.Group> filterGroups = new ArrayList<>();
                final Set<String> missingFields = new TreeSet<>();
                for (PendingFilterGroup group : groups) {
                    // Each of the must-filter fields identified must be returned as a
                    // SELECT item, which is then flagged as must-filter.
                    final BitSet mustFilterFields = new BitSet();
                    // Each of the bypass fields identified must be returned as a
                    // SELECT item, which is then flagged as a bypass field for the
                    // consumer.
                    final BitSet mustFilterBypassFields = new BitSet();
                    forEach(
                            selectQualifieds,
                            (qualified, i) -> {
                                if (qualified == null) {
                                    return;
                                }
                                if (group.qualifieds.remove(qualified)) {
                                    // SELECT item #i referenced a must-filter column that was not
                                    // filtered in the WHERE or HAVING. It becomes a must-filter
                                    // column for our consumer.
                                    mustFilterFields.set(i);
                                }
                                if (group.bypassQualifieds.remove(qualified)) {
                                    // SELECT item #i referenced a bypass column that was not
                                    // filtered
                                    // in the WHERE or HAVING. It becomes a bypass column for our
                                    // consumer.
                                    mustFilterBypassFields.set(i);
                                }
                            });

                    // If there are must-filter fields that are not in the SELECT clause
                    // and there were no bypass-fields on this table, this is an error.
                    if (!group.qualifieds.isEmpty() && mustFilterBypassFields.isEmpty()) {
                        group.qualifieds.forEach(q -> missingFields.add(q.suffix().get(0)));
                    }
                    // Remaining must-filter fields can be defused by a bypass-field,
                    // so we pass this to the consumer.
                    final Set<SqlQualified> remnantMustFilterFields =
                            new LinkedHashSet<>(group.remnantQualifieds);
                    remnantMustFilterFields.addAll(group.qualifieds);
                    filterGroups.add(
                            new FilterRequirement.Group(
                                    ImmutableBitSet.fromBitSet(mustFilterFields),
                                    ImmutableBitSet.fromBitSet(mustFilterBypassFields),
                                    remnantMustFilterFields));
                }
                if (!missingFields.isEmpty()) {
                    throw newValidationError(
                            select, RESOURCE.mustFilterFieldsMissing(missingFields.toString()));
                }
                ns.filterRequirement = new FilterRequirement(filterGroups);
            }
        }
    }

    /**
     * Filter requirements of a table instance read by a SELECT, in terms of the columns of the FROM
     * items, while they are being defused.
     */
    private static class PendingFilterGroup {
        /** Must-filter fields that have not been filtered yet. */
        final Set<SqlQualified> qualifieds = new LinkedHashSet<>();

        /** Bypass fields that can defuse this group's requirements. */
        final Set<SqlQualified> bypassQualifieds = new LinkedHashSet<>();

        /** Must-filter fields that can only be defused by a bypass field. */
        final Set<SqlQualified> remnantQualifieds;

        PendingFilterGroup(Set<SqlQualified> remnantQualifieds) {
            this.remnantQualifieds = remnantQualifieds;
        }
    }

    @Override
    public void validateWith(SqlWith with, SqlValidatorScope scope) {
        final SqlValidatorNamespace namespace = getNamespaceOrThrow(with);
        validateNamespace(namespace, unknownType);
    }

    @Override
    public void validateWithItem(SqlWithItem withItem) {
        SqlNodeList columnList = withItem.columnList;
        if (columnList != null) {
            final RelDataType rowType = getValidatedNodeType(withItem.query);
            final int fieldCount = rowType.getFieldCount();
            if (columnList.size() != fieldCount) {
                throw newValidationError(columnList, RESOURCE.columnCountMismatch());
            }
            SqlValidatorUtil.checkIdentifierListForDuplicates(columnList, validationErrorFunction);
        } else {
            // Luckily, field names have not been make unique yet.
            final List<String> fieldNames = getValidatedNodeType(withItem.query).getFieldNames();
            final int i = Util.firstDuplicate(fieldNames);
            if (i >= 0) {
                throw newValidationError(
                        withItem.query, RESOURCE.duplicateColumnAndNoColumnList(fieldNames.get(i)));
            }
        }
    }

    @Override
    public void validateSequenceValue(SqlValidatorScope scope, SqlIdentifier id) {
        // Resolve identifier as a table.
        final SqlValidatorScope.ResolvedImpl resolved = new SqlValidatorScope.ResolvedImpl();
        scope.resolveTable(
                id.names, catalogReader.nameMatcher(), SqlValidatorScope.Path.EMPTY, resolved);
        if (resolved.count() != 1) {
            throw newValidationError(id, RESOURCE.tableNameNotFound(id.toString()));
        }
        // We've found a table. But is it a sequence?
        final SqlValidatorNamespace ns = resolved.only().namespace;
        if (ns instanceof TableNamespace) {
            final Table table = getTable(ns).table();
            switch (table.getJdbcTableType()) {
                case SEQUENCE:
                case TEMPORARY_SEQUENCE:
                    return;
                default:
                    break;
            }
        }
        throw newValidationError(id, RESOURCE.notASequence(id.toString()));
    }

    @Override
    public TypeCoercion getTypeCoercion() {
        assert config.typeCoercionEnabled();
        return this.typeCoercion;
    }

    @Override
    public Config config() {
        return requireNonNull(this.config, "config");
    }

    @Override
    public SqlValidator transform(UnaryOperator<Config> transform) {
        this.config = requireNonNull(transform.apply(this.config), "config");
        return this;
    }

    /**
     * Validates the ORDER BY clause of a SELECT statement.
     *
     * @param select Select statement
     */
    protected void validateOrderList(SqlSelect select) {
        // ORDER BY is validated in a scope where aliases in the SELECT clause
        // are visible. For example, "SELECT empno AS x FROM emp ORDER BY x"
        // is valid.
        rewriteOrderByAll(select);
        SqlNodeList orderList = select.getOrderList();
        if (orderList == null) {
            return;
        }
        if (!shouldAllowIntermediateOrderBy()) {
            if (!cursorSet.contains(select)) {
                throw newValidationError(select, RESOURCE.invalidOrderByPos());
            }
        }
        final SqlValidatorScope orderScope = getOrderScope(select);
        requireNonNull(orderScope, "orderScope");

        // Replace unqualified common columns of NATURAL or USING joins with
        // qualified references (or a COALESCE call for FULL JOIN) before regular
        // expansion, which performs name resolution and would fail with an
        // ambiguity error for the original item.
        final SelectScope selectScope = getRawSelectScopeNonNull(select);
        List<SqlNode> expandList = new ArrayList<>();
        for (SqlNode orderItem : orderList) {
            SqlNode expandedCommon = expandCommonColumnInOrderBy(orderItem, select, selectScope);
            expandList.add(expand(expandedCommon, orderScope));
        }

        SqlNodeList expandedOrderList = new SqlNodeList(expandList, orderList.getParserPosition());
        select.setOrderBy(expandedOrderList);

        for (SqlNode orderItem : expandedOrderList) {
            validateOrderItem(select, orderItem);
        }
    }

    /**
     * Expands an unqualified reference to a common column of a NATURAL or USING join that appears
     * in an ORDER BY item, including inside a DESCENDING, NULLS FIRST, or NULLS LAST wrapper.
     */
    private SqlNode expandCommonColumnInOrderBy(
            SqlNode orderItem, SqlSelect select, SelectScope selectScope) {
        if (orderItem instanceof SqlIdentifier) {
            return expandCommonColumn(select, orderItem, selectScope, false);
        }
        if (orderItem instanceof SqlCall) {
            final SqlCall call = (SqlCall) orderItem;
            switch (call.getKind()) {
                case DESCENDING:
                case NULLS_FIRST:
                case NULLS_LAST:
                    final List<SqlNode> operands = call.getOperandList();
                    final SqlNode expanded =
                            expandCommonColumnInOrderBy(operands.get(0), select, selectScope);
                    if (expanded != operands.get(0)) {
                        return call.getOperator().createCall(call.getParserPosition(), expanded);
                    }
                    return orderItem;
                default:
                    return orderItem;
            }
        }
        return orderItem;
    }

    /**
     * Expands a single "*" or "t.*" select item into its underlying columns, for a GROUP BY ALL /
     * ORDER BY ALL rewrite.
     *
     * <p>Calls the private {@code expandStar} core directly (not the public {@code
     * expandStar(SqlNodeList, SqlSelect, boolean)} wrapper), with fresh collections: the wrapper
     * would derive types over every select item and mark the expanded list, poisoning {@link
     * AggregatingSelectScope}'s memoized grouping set with the not-yet-rewritten placeholder. The
     * fresh {@code items}/{@code fields} must stay paired for NATURAL/USING index alignment.
     */
    private List<SqlNode> expandStarForAllRewrite(SqlSelect select, SqlNode starItem) {
        final SelectScope scope = (SelectScope) getWhereScope(select);
        final List<SqlNode> items = new ArrayList<>();
        expandStar(
                items,
                catalogReader.nameMatcher().createSet(),
                PairList.of(),
                false,
                scope,
                starItem,
                false);
        return items;
    }

    protected void rewriteOrderByAll(SqlSelect select) {
        final SqlNodeList orderList = select.getOrderList();
        if (orderList == null || orderList.size() != 1) {
            return;
        }

        SqlNode node = orderList.get(0);
        boolean desc = false;
        SqlKind nulls = null;

        while (node instanceof SqlCall) {
            final SqlKind kind = node.getKind();
            if (kind == SqlKind.NULLS_FIRST || kind == SqlKind.NULLS_LAST) {
                nulls = kind;
                node = ((SqlCall) node).operand(0);
            } else if (kind == SqlKind.DESCENDING) {
                desc = true;
                node = ((SqlCall) node).operand(0);
            } else {
                break;
            }
        }

        if (node.getKind() != SqlKind.ORDER_BY_ALL) {
            return;
        }
        final SqlParserPos pos = orderList.getParserPosition();
        final List<SqlNode> keys = new ArrayList<>();

        for (SqlNode selectItem : select.getSelectList()) {
            final SqlNode expr = SqlUtil.stripAs(selectItem);
            if (expr instanceof SqlIdentifier && ((SqlIdentifier) expr).isStar()) {
                for (SqlNode column : expandStarForAllRewrite(select, expr)) {
                    keys.add(applyOrderByAllDirection(column, desc, nulls, pos));
                }
                continue;
            }
            keys.add(applyOrderByAllDirection(expr, desc, nulls, pos));
        }
        select.setOrderBy(new SqlNodeList(keys, pos));
    }

    /**
     * Wraps a single ORDER BY ALL key with the optional descending direction and null-ordering that
     * apply to every expanded key.
     */
    private static SqlNode applyOrderByAllDirection(
            SqlNode key, boolean desc, @Nullable SqlKind nulls, SqlParserPos pos) {
        SqlNode result = key;
        if (desc) {
            result = SqlStdOperatorTable.DESC.createCall(pos, result);
        }
        if (nulls == SqlKind.NULLS_FIRST) {
            result = SqlStdOperatorTable.NULLS_FIRST.createCall(pos, result);
        } else if (nulls == SqlKind.NULLS_LAST) {
            result = SqlStdOperatorTable.NULLS_LAST.createCall(pos, result);
        }
        return result;
    }

    /**
     * Validates an item in the GROUP BY clause of a SELECT statement.
     *
     * @param select Select statement
     * @param groupByItem GROUP BY clause item
     */
    private void validateGroupByItem(SqlSelect select, SqlNode groupByItem) {
        final SqlValidatorScope groupByScope = getGroupScope(select);
        validateGroupByExpr(groupByItem, groupByScope);
        groupByScope.validateExpr(groupByItem);
    }

    private void validateGroupByExpr(SqlNode groupByItem, SqlValidatorScope groupByScope) {
        switch (groupByItem.getKind()) {
            case GROUP_BY_DISTINCT:
                SqlCall call = (SqlCall) groupByItem;
                for (SqlNode operand : call.getOperandList()) {
                    validateGroupByExpr(operand, groupByScope);
                }
                break;
            case GROUPING_SETS:
            case ROLLUP:
            case CUBE:
                call = (SqlCall) groupByItem;
                for (SqlNode operand : call.getOperandList()) {
                    validateExpr(operand, groupByScope);
                }
                break;
            default:
                validateExpr(groupByItem, groupByScope);
        }
    }

    /**
     * Validates an item in the ORDER BY clause of a SELECT statement.
     *
     * @param select Select statement
     * @param orderItem ORDER BY clause item
     */
    private void validateOrderItem(SqlSelect select, SqlNode orderItem) {
        switch (orderItem.getKind()) {
            case DESCENDING:
                validateFeature(
                        RESOURCE.sQLConformance_OrderByDesc(), orderItem.getParserPosition());
                validateOrderItem(select, ((SqlCall) orderItem).operand(0));
                return;
            default:
                break;
        }

        final SqlValidatorScope orderScope = getOrderScope(select);
        validateExpr(orderItem, orderScope);
        final SqlNode key = SqlUtil.stripOrderModifiers(orderItem);
        SqlValidatorUtil.validateGeographyOrderKey(
                this, key, deriveType(orderScope, expandOrderExpr(select, key)));
    }

    @Override
    public SqlNode expandOrderExpr(SqlSelect select, SqlNode orderExpr) {
        final SqlNode orderExpr2 = new OrderExpressionExpander(select, orderExpr).go();
        if (orderExpr2 == orderExpr) {
            return orderExpr2;
        }

        final SqlValidatorScope scope = getOrderScope(select);
        inferUnknownTypes(unknownType, scope, orderExpr2);
        final RelDataType type = deriveType(scope, orderExpr2);
        setValidatedNodeType(orderExpr2, type);
        if (!type.isMeasure()) {
            return orderExpr2;
        }

        final SqlNode orderExpr3 = measureToValue(orderExpr2);
        final RelDataType type3 = deriveType(scope, orderExpr3);
        setValidatedNodeType(orderExpr3, type3);
        return orderExpr3;
    }

    private static SqlNode measureToValue(SqlNode e) {
        if (e.getKind() == SqlKind.V2M) {
            return ((SqlCall) e).operand(0);
        }
        return SqlInternalOperators.M2V.createCall(e.getParserPosition(), e);
    }

    /**
     * Validates the GROUP BY clause of a SELECT statement. This method is called even if no GROUP
     * BY clause is present.
     */
    protected void validateGroupClause(SqlSelect select) {
        rewriteGroupByAll(select);
        rewriteGroupingStar(select);
        SqlNodeList groupList = select.getGroup();
        if (groupList == null) {
            return;
        }
        final String clause = "GROUP BY";
        validateNoAggs(aggOrOverFinder, groupList, clause);
        final SqlValidatorScope groupScope = getGroupScope(select);

        // expand the expression in group list.
        List<SqlNode> expandedList = new ArrayList<>();
        // Validate that GROUP BY items do not qualify common columns
        // in conformances where it is disallowed (e.g. Oracle, Presto).
        // This must run before expansion, because expansion generates
        // qualified identifiers that should not trigger this validation.
        if (!config.conformance().allowQualifyingCommonColumn()) {
            final SqlNode from = select.getFrom();
            if (from instanceof SqlJoin) {
                validateNoQualifiedCommonColumns(
                        groupList, (SqlJoin) from, getRawSelectScopeNonNull(select));
            }
        }
        for (SqlNode groupItem : groupList) {
            SqlNode expandedItem = extendedExpand(groupItem, groupScope, select, Clause.GROUP_BY);
            expandedList.add(expandedItem);
        }
        groupList = new SqlNodeList(expandedList, groupList.getParserPosition());
        select.setGroupBy(groupList);
        inferUnknownTypes(unknownType, groupScope, groupList);
        for (SqlNode groupItem : expandedList) {
            validateGroupByItem(select, groupItem);
        }

        // Nodes in the GROUP BY clause are expressions except if they are calls
        // to the GROUPING SETS, ROLLUP or CUBE operators; these operators are not
        // expressions, because they do not have a type.
        for (SqlNode node : groupList) {
            switch (node.getKind()) {
                case GROUP_BY_DISTINCT:
                case GROUPING_SETS:
                case ROLLUP:
                case CUBE:
                    node.validate(this, groupScope);
                    break;
                default:
                    node.validateExpr(this, groupScope);
            }
        }

        // Derive the type of each GROUP BY item. We don't need the type, but
        // it resolves functions, and that is necessary for deducing
        // monotonicity.
        final SqlValidatorScope selectScope = getSelectScope(select);
        AggregatingSelectScope aggregatingScope = null;
        if (selectScope instanceof AggregatingSelectScope) {
            aggregatingScope = (AggregatingSelectScope) selectScope;
        }
        for (SqlNode groupItem : groupList) {
            if (groupItem instanceof SqlNodeList && ((SqlNodeList) groupItem).isEmpty()) {
                continue;
            }
            validateGroupItem(groupScope, aggregatingScope, groupItem);
        }

        SqlNode agg = aggFinder.findAgg(groupList);
        if (agg != null) {
            throw newValidationError(agg, RESOURCE.aggregateIllegalInClause(clause));
        }
    }

    /**
     * If GROUP BY clause is the {@code GROUP BY ALL} placeholder, replaces it with every
     * non-aggregated expression from the SELECT clause.
     */
    private void rewriteGroupByAll(SqlSelect select) {
        final SqlNodeList groupList = select.getGroup();
        if (groupList == null
                || groupList.size() != 1
                || groupList.get(0).getKind() != SqlKind.GROUP_BY_ALL) {
            return;
        }
        final List<SqlNode> keys = new ArrayList<>();
        for (SqlNode selectItem : select.getSelectList()) {
            if (SqlValidatorUtil.isMeasure(selectItem)) {
                continue;
            }
            final SqlNode expr = SqlUtil.stripAs(selectItem);
            if (expr instanceof SqlIdentifier && ((SqlIdentifier) expr).isStar()) {
                for (SqlNode column : expandStarForAllRewrite(select, expr)) {
                    if (aggOrOverFinder.findAgg(column) == null) {
                        keys.add(column);
                    }
                }
                continue;
            }
            if (aggOrOverFinder.findAgg(expr) == null) {
                keys.add(expr);
            }
        }
        select.setGroupBy(new SqlNodeList(keys, groupList.getParserPosition()));
    }

    /**
     * If the conformance allows {@code *} as a grouping element, rewrites it into a {@code ROW} of
     * every input column. A grouping set containing all input columns does not merge any rows
     * (except identical duplicates), yielding the non-aggregated "detail" rows.
     *
     * <p>A star may appear only in the well-defined positions of this syntax: as a complete
     * grouping set ({@code GROUPING SETS (*)}), as an element of a grouping set ({@code GROUPING
     * SETS ((deptno), (*))}), or as an argument of ROLLUP or CUBE ({@code ROLLUP (deptno, *)}),
     * including grouping constructs nested within GROUPING SETS. It may not appear at the top level
     * of GROUP BY, nor inside other expressions.
     *
     * @see SqlConformance#isGroupingSetsStarAllowed()
     */
    private void rewriteGroupingStar(SqlSelect select) {
        if (!config.conformance().isGroupingSetsStarAllowed()) {
            return;
        }
        final SqlNodeList groupList = select.getGroup();
        if (groupList == null) {
            return;
        }
        boolean changed = false;
        final List<SqlNode> newItems = new ArrayList<>();
        for (SqlNode groupItem : groupList) {
            final SqlNode newItem = rewriteGroupingStarNode(groupItem, select);
            if (newItem != groupItem) {
                changed = true;
            }
            newItems.add(newItem);
        }
        if (changed) {
            select.setGroupBy(new SqlNodeList(newItems, groupList.getParserPosition()));
        }
    }

    /**
     * Recursively rewrites bare {@code *} grouping elements into a ROW of all input columns.
     * Descends only into the constructs in which the grouping star syntax is defined: the operands
     * of GROUPING SETS, ROLLUP and CUBE calls, the elements of the ROW tuples that make up a
     * grouping set, and the grouping elements wrapped by GROUP BY DISTINCT. A star nested inside
     * any other expression, say {@code GROUPING SETS (ABS(*))}, is not expanded; validation of that
     * expression fails because {@code *} is not a known column.
     */
    private SqlNode rewriteGroupingStarNode(SqlNode node, SqlSelect select) {
        if (node instanceof SqlIdentifier) {
            final SqlIdentifier id = (SqlIdentifier) node;
            if (id.isStar() && id.names.size() == 1) {
                return starToRow(select, id.getParserPosition());
            }
            return node;
        }
        if (node instanceof SqlNodeList) {
            final SqlNodeList list = (SqlNodeList) node;
            List<@Nullable SqlNode> newItems = null;
            int i = 0;
            for (SqlNode item : list) {
                final SqlNode newItem = rewriteGroupingStarNode(item, select);
                if (newItem != item) {
                    if (newItems == null) {
                        newItems = new ArrayList<@Nullable SqlNode>(list.getList());
                    }
                    newItems.set(i, newItem);
                }
                i++;
            }
            return newItems == null ? node : new SqlNodeList(newItems, list.getParserPosition());
        }
        if (node instanceof SqlCall && isGroupingStarContainer((SqlCall) node)) {
            final SqlCall call = (SqlCall) node;
            final List<SqlNode> operands = call.getOperandList();
            List<SqlNode> newOperands = null;
            for (int i = 0; i < operands.size(); i++) {
                final SqlNode operand = operands.get(i);
                final SqlNode newOperand = rewriteGroupingStarNode(operand, select);
                if (newOperand != operand) {
                    if (newOperands == null) {
                        newOperands = new ArrayList<>(operands);
                    }
                    newOperands.set(i, newOperand);
                }
            }
            if (newOperands != null) {
                return call.getOperator().createCall(call.getParserPosition(), newOperands);
            }
        }
        return node;
    }

    /**
     * Returns whether a call may directly contain a bare {@code *} grouping element: a GROUPING
     * SETS, ROLLUP or CUBE sub-clause, a ROW tuple within one of those clauses, or the wrapper that
     * GROUP BY DISTINCT places around its grouping elements.
     */
    private static boolean isGroupingStarContainer(SqlCall call) {
        switch (call.getKind()) {
            case GROUPING_SETS:
            case ROLLUP:
            case CUBE:
            case ROW:
            case GROUP_BY_DISTINCT:
                return true;
            default:
                return false;
        }
    }

    /**
     * Builds a {@code ROW} of every input column of the FROM clause, expanding a bare grouping
     * {@code *}.
     */
    private SqlNode starToRow(SqlSelect select, SqlParserPos pos) {
        final SqlIdentifier star = SqlIdentifier.star(pos);
        final List<SqlNode> columns = expandStarForAllRewrite(select, star);
        if (columns.isEmpty()) {
            throw newValidationError(star, RESOURCE.selectStarRequiresFrom());
        }
        return SqlStdOperatorTable.ROW.createCall(pos, columns);
    }

    private void validateGroupItem(
            SqlValidatorScope groupScope,
            @Nullable AggregatingSelectScope aggregatingScope,
            SqlNode groupItem) {
        switch (groupItem.getKind()) {
            case GROUP_BY_DISTINCT:
                for (SqlNode sqlNode : ((SqlCall) groupItem).getOperandList()) {
                    validateGroupItem(groupScope, aggregatingScope, sqlNode);
                }
                break;
            case GROUPING_SETS:
            case ROLLUP:
            case CUBE:
                validateGroupingSets(groupScope, aggregatingScope, (SqlCall) groupItem);
                break;
            default:
                if (groupItem instanceof SqlNodeList) {
                    for (SqlNode item : (SqlNodeList) groupItem) {
                        validateGroupItem(groupScope, aggregatingScope, item);
                    }
                    break;
                }
                final RelDataType type = deriveType(groupScope, groupItem);
                SqlValidatorUtil.validateGeographyHashKey(this, groupItem, type, "GROUP BY");
                setValidatedNodeType(groupItem, type);
        }
    }

    private void validateGroupingSets(
            SqlValidatorScope groupScope,
            @Nullable AggregatingSelectScope aggregatingScope,
            SqlCall groupItem) {
        for (SqlNode node : groupItem.getOperandList()) {
            validateGroupItem(groupScope, aggregatingScope, node);
        }
    }

    protected void validateWhereClause(SqlSelect select) {
        // validate WHERE clause
        final SqlNode where = select.getWhere();
        if (where == null) {
            return;
        }
        final SqlValidatorScope whereScope = getWhereScope(select);
        final SqlNode expandedWhere = expand(where, whereScope);
        select.setWhere(expandedWhere);
        validateWhereOrOn(whereScope, expandedWhere, "WHERE");
    }

    protected void validateWhereOrOn(SqlValidatorScope scope, SqlNode condition, String clause) {
        validateNoAggs(aggOrOverOrGroupFinder, condition, clause);
        inferUnknownTypes(booleanType, scope, condition);
        condition.validate(this, scope);

        final RelDataType type = deriveType(scope, condition);
        if (!isReturnBooleanType(type)) {
            throw newValidationError(condition, RESOURCE.condMustBeBoolean(clause));
        }

        // Sub-queries used as expressions cannot forward must-filter
        // requirements to the enclosing query; enforce them here (fail-closed).
        validateSubQueriesFilterRequirement(condition);
    }

    private static boolean isReturnBooleanType(RelDataType relDataType) {
        if (relDataType instanceof RelRecordType) {
            RelRecordType recordType = (RelRecordType) relDataType;
            checkState(
                    recordType.getFieldList().size() == 1,
                    "sub-query as condition must return only one column");
            RelDataTypeField recordField = recordType.getFieldList().get(0);
            return SqlTypeUtil.inBooleanFamily(recordField.getType());
        }
        return SqlTypeUtil.inBooleanFamily(relDataType);
    }

    protected void validateHavingClause(SqlSelect select) {
        // HAVING is validated in the scope after groups have been created.
        // For example, in "SELECT empno FROM emp WHERE empno = 10 GROUP BY
        // deptno HAVING empno = 10", the reference to 'empno' in the HAVING
        // clause is illegal.
        SqlNode having = select.getHaving();
        if (having == null) {
            return;
        }
        SqlNode originalHaving = having;
        final AggregatingScope havingScope = (AggregatingScope) getSelectScope(select);
        if (config.conformance().isHavingAlias()) {
            SqlNode newExpr = extendedExpand(having, havingScope, select, Clause.HAVING);
            if (having != newExpr) {
                having = newExpr;
                select.setHaving(newExpr);
            }
        }
        if (SqlUtil.containsCall(having, call -> call.getOperator() instanceof SqlOverOperator)) {
            throw newValidationError(originalHaving, RESOURCE.windowInHavingNotAllowed());
        }
        inferUnknownTypes(booleanType, havingScope, having);
        havingScope.checkAggregateExpr(having, true);
        having.validate(this, havingScope);
        final RelDataType type = deriveType(havingScope, having);
        if (!SqlTypeUtil.inBooleanFamily(type)) {
            throw newValidationError(having, RESOURCE.havingMustBeBoolean());
        }

        // Sub-queries used as expressions cannot forward must-filter
        // requirements to the enclosing query; enforce them here (fail-closed).
        validateSubQueriesFilterRequirement(having);
    }

    /**
     * Validates that SELECT items do not qualify common columns in conformances where it is
     * disallowed (e.g. Oracle, Presto).
     */
    private void validateSelectCommonColumns(SqlNodeList selectItems, SqlSelect select) {
        if (!config().conformance().allowQualifyingCommonColumn()) {
            final SqlNode from = select.getFrom();
            if (from instanceof SqlJoin) {
                validateNoQualifiedCommonColumns(
                        selectItems, (SqlJoin) from, getRawSelectScopeNonNull(select));
            }
        }
    }

    protected RelDataType validateSelectList(
            final SqlNodeList selectItems, SqlSelect select, RelDataType targetRowType) {
        // First pass, ensure that aliases are unique. "*" and "TABLE.*" items
        // are ignored.

        // Rewrite scalar sub-queries whose single select item is an aggregate
        // over outer columns. The aggregate belongs to the outer query per SQL
        // standard, but only if the current conformance allows this non-standard
        // correlated-aggregate construct. If the conformance does not allow it,
        // validate that no such construct is present.
        validateCorrelatedAggregates(select);

        // Validate SELECT list. Expand terms of the form "*" or "TABLE.*".
        final SqlValidatorScope selectScope = getSelectScope(select);
        final List<SqlNode> expandedSelectItems = new ArrayList<>();
        final Set<String> aliases = new HashSet<>();
        final PairList<String, RelDataType> fieldList = PairList.of();
        // Populated during select expansion when SqlConformance.isSelectAlias != UNSUPPORTED
        final Map<String, SqlNode> expansions = new HashMap<>();

        // Validate that SELECT items do not qualify common columns
        // in conformances where it is disallowed (e.g. Oracle, Presto).
        // This must run before expansion, because expansion generates
        // qualified identifiers that should not trigger this validation.
        validateSelectCommonColumns(selectItems, select);

        for (SqlNode selectItem : selectItems) {
            if (selectItem instanceof SqlSelect) {
                handleScalarSubQuery(
                        select, (SqlSelect) selectItem, expandedSelectItems, aliases, fieldList);
            } else {
                // Use the field list size to record the field index
                // because the select item may be a STAR(*), which could have been expanded.
                final int fieldIdx = fieldList.size();
                final RelDataType fieldType =
                        targetRowType.isStruct() && targetRowType.getFieldCount() > fieldIdx
                                ? targetRowType.getFieldList().get(fieldIdx).getType()
                                : unknownType;
                expandSelectItem(
                        selectItem,
                        select,
                        fieldType,
                        expandedSelectItems,
                        aliases,
                        fieldList,
                        expansions,
                        false);
            }
        }

        // Create the new select list with expanded items.  Pass through
        // the original parser position so that any overall failures can
        // still reference the original input text.
        SqlNodeList newSelectList =
                new SqlNodeList(expandedSelectItems, selectItems.getParserPosition());
        if (config.identifierExpansion()) {
            select.setSelectList(newSelectList);
        }
        getRawSelectScopeNonNull(select).setExpandedSelectList(expandedSelectItems);

        // TODO: when SELECT appears as a value sub-query, should be using
        // something other than unknownType for targetRowType
        inferUnknownTypes(targetRowType, selectScope, newSelectList);

        final boolean aggregate = isAggregate(select) || select.isDistinct();
        for (SqlNode selectItem : expandedSelectItems) {
            if (SqlValidatorUtil.isMeasure(selectItem) && aggregate) {
                throw newValidationError(selectItem, RESOURCE.measureInAggregateQuery());
            }
            validateNoAggs(groupFinder, selectItem, "SELECT");
            validateExpr(selectItem, selectScope);
        }

        return typeFactory.createStructType(fieldList);
    }

    /**
     * Rewrites scalar sub-queries in the SELECT list whose single select item is an aggregate
     * function whose arguments reference only outer columns. Per the SQL standard, such aggregates
     * belong to the outer query.
     *
     * <p>The algorithm is:
     *
     * <ol>
     *   <li>For each item in the SELECT list, check whether it is a scalar sub-query, optionally
     *       wrapped in {@code AS} or {@code WITH}.
     *   <li>Inside the sub-query, require the SELECT list to contain exactly one item, and that
     *       item to be an aggregate function call.
     *   <li>Require every argument of the aggregate to reference only columns from the outer query
     *       (no inner columns), and to contain no nested sub-queries.
     *   <li>If all conditions hold, lift the aggregate out of the sub-query: keep the aggregate in
     *       the outer SELECT list, and guard it with {@code (SELECT 1 FROM ... LIMIT 1) IS NOT
     *       NULL}. The result is equivalent because the aggregate is evaluated over the outer rows,
     *       but yields NULL whenever the inner query has no rows (as the original scalar sub-query
     *       would).
     *   <li>If the outer query becomes an aggregate query as a result, upgrade its SELECT clause
     *       scope from {@link SelectScope} to {@link AggregatingSelectScope}.
     * </ol>
     *
     * <p>For example,
     *
     * <blockquote>
     *
     * <pre>
     * WITH aa(a) AS (VALUES 1, 2, 3),
     *      t(x) AS (VALUES 10, 20, 30)
     * SELECT (SELECT sum(a) FROM t) FROM aa
     * </pre>
     *
     * </blockquote>
     *
     * is rewritten to
     *
     * <blockquote>
     *
     * <pre>
     * WITH aa(a) AS (VALUES 1, 2, 3),
     *      t(x) AS (VALUES 10, 20, 30)
     * SELECT CASE WHEN (SELECT 1 FROM t LIMIT 1) IS NOT NULL
     *        THEN sum(a) END FROM aa
     * </pre>
     *
     * </blockquote>
     */
    private void rewriteOuterAggregatesInSelectList(SqlSelect select) {
        final SqlNodeList selectItems = select.getSelectList();
        if (selectItems == null) {
            return;
        }
        final SqlValidatorScope selectScope = getSelectScope(select);
        final boolean wasAggregate = isAggregate(select);
        for (int i = 0; i < selectItems.size(); i++) {
            final SqlNode selectItem = selectItems.get(i);
            final SqlNode rewrittenItem = rewriteOuterAggregateItem(selectScope, selectItem);
            if (rewrittenItem != selectItem) {
                selectItems.set(i, rewrittenItem);
            }
        }
        // The rewrite may have introduced an aggregate into a query that was not
        // previously aggregate. Update the SELECT clause scope accordingly so that
        // subsequent validation and conversion see an AggregatingSelectScope.
        if (!wasAggregate && isAggregate(select)) {
            SqlValidatorScope scope = clauseScopes.get(IdPair.of(select, Clause.SELECT));
            if (scope instanceof AggregatingSelectScope) {
                scope = ((AggregatingSelectScope) scope).getParent();
            }
            clauseScopes.put(
                    IdPair.of(select, Clause.SELECT),
                    new AggregatingSelectScope(requireNonNull(scope, "scope"), select, false));
        }
    }

    /** Applies conformance rules to correlated aggregates. */
    protected void validateCorrelatedAggregates(SqlSelect select) {
        if (config.conformance().isCorrelatedAggregateAllowed()) {
            rewriteOuterAggregatesInSelectList(select);
        } else {
            checkNoCorrelatedAggregatesInSelectList(select);
        }
    }

    private void checkNoCorrelatedAggregatesInSelectList(SqlSelect select) {
        final SqlNodeList selectItems = select.getSelectList();
        if (selectItems == null) {
            return;
        }
        final SqlValidatorScope selectScope = getSelectScope(select);
        for (SqlNode selectItem : selectItems) {
            final SqlSelect subQuery = findScalarSubQuerySelect(selectItem);
            if (subQuery == null) {
                continue;
            }
            final SqlNode aggExpr = findCorrelatedAggregate(subQuery, selectScope);
            if (aggExpr != null) {
                throw newValidationError(aggExpr, RESOURCE.correlatedAggregateNotAllowed());
            }
        }
    }

    /**
     * Rewrites a single SELECT list item if it is a scalar sub-query containing an aggregate over
     * outer columns.
     *
     * @return the rewritten expression, or {@code selectItem} if no rewrite applies
     */
    private SqlNode rewriteOuterAggregateItem(SqlValidatorScope parentScope, SqlNode selectItem) {
        final SqlSelect subQuery = findScalarSubQuerySelect(selectItem);
        if (subQuery == null) {
            return selectItem;
        }
        // Unwrap AS.
        SqlNode expr = selectItem;
        SqlIdentifier alias = null;
        if (SqlUtil.isCallTo(selectItem, SqlStdOperatorTable.AS)) {
            SqlCall asCall = (SqlCall) selectItem;
            expr = asCall.operand(0);
            alias = asCall.operand(1);
        }
        final SqlBasicCall scalarSubQuery = (SqlBasicCall) expr;
        final SqlNode query = scalarSubQuery.operand(0);
        final SqlNode rewrittenSubQuery = rewriteOuterAggregate(query, subQuery, parentScope);
        if (rewrittenSubQuery == query) {
            return selectItem;
        }
        SqlNode result = rewrittenSubQuery;
        if (alias != null) {
            result =
                    SqlStdOperatorTable.AS.createCall(
                            selectItem.getParserPosition(), rewrittenSubQuery, alias);
        }
        return result;
    }

    /**
     * Extracts the {@link SqlSelect} from a SELECT list item that is a scalar sub-query, optionally
     * wrapped in {@code AS}.
     *
     * @return the sub-query's SELECT, or {@code null} if the item is not a scalar sub-query
     */
    private @Nullable SqlSelect findScalarSubQuerySelect(SqlNode selectItem) {
        SqlNode expr = selectItem;
        if (SqlUtil.isCallTo(selectItem, SqlStdOperatorTable.AS)) {
            expr = ((SqlCall) selectItem).operand(0);
        }
        if (!SqlUtil.isCallTo(expr, SqlStdOperatorTable.SCALAR_QUERY)) {
            return null;
        }
        final SqlNode query = ((SqlBasicCall) expr).operand(0);
        return query instanceof SqlWith
                ? (SqlSelect) ((SqlWith) query).body
                : query instanceof SqlSelect ? (SqlSelect) query : null;
    }

    /**
     * Finds the single select item of a scalar sub-query that can be lifted to the outer query.
     * Such an item contains at least one aggregate function and references only columns from the
     * outer query, so per the SQL standard it belongs to the outer query.
     *
     * <p>The item may be a bare aggregate call (e.g. {@code sum(a)}) or an expression over
     * aggregates of outer columns (e.g. {@code sum(a) + sum(b)}). It is not lifted if any column
     * reference resolves to an inner column, which covers mixed cases such as {@code sum(a) +
     * sum(x)} where {@code x} is an inner column.
     *
     * @return the liftable select item, or {@code null} if none applies
     */
    private @Nullable SqlNode findCorrelatedAggregate(
            SqlSelect subQuery, SqlValidatorScope parentScope) {
        final SqlNodeList subSelectItems = SqlNonNullableAccessors.getSelectList(subQuery);
        if (subSelectItems.size() != 1) {
            return null;
        }
        if (subQuery.getGroup() != null && !subQuery.getGroup().isEmpty()) {
            return null;
        }
        SqlNode subSelectItem = subSelectItems.get(0);
        if (SqlUtil.isCallTo(subSelectItem, SqlStdOperatorTable.AS)) {
            subSelectItem = ((SqlCall) subSelectItem).operand(0);
        }
        if (aggFinder.findAgg(subSelectItem) == null) {
            return null;
        }
        final SqlValidatorScope subScope = getSelectScope(subQuery);
        final SqlValidatorScope operandScope =
                subScope instanceof AggregatingSelectScope
                        ? ((AggregatingSelectScope) subScope).parent
                        : subScope;
        if (!referencesOnlyOuterColumns(subSelectItem, parentScope, operandScope)) {
            return null;
        }
        return subSelectItem;
    }

    /**
     * Rewrites a scalar sub-query whose single select item is an aggregate function whose arguments
     * reference only outer columns. The aggregate is pulled out to the enclosing query, and the
     * sub-query's select item is replaced with the constant 1.
     *
     * @return the rewritten sub-query expression, or {@code subQuery} if no rewrite applies
     */
    private SqlNode rewriteOuterAggregate(
            SqlNode originalQuery, SqlSelect subQuery, SqlValidatorScope parentScope) {
        final SqlNode aggExpr = findCorrelatedAggregate(subQuery, parentScope);
        if (aggExpr == null) {
            return originalQuery;
        }
        final SqlNodeList subSelectItems = SqlNonNullableAccessors.getSelectList(subQuery);
        // Rewrite: replace aggregate with 1 in a new sub-query, and multiply
        // by the aggregate in the outer query.
        final SqlLiteral one = SqlLiteral.createExactNumeric("1", SqlParserPos.ZERO);
        final SqlNodeList newSubSelectItems =
                new SqlNodeList(ImmutableList.of(one), subSelectItems.getParserPosition());
        final SqlNodeList keywordList = (SqlNodeList) subQuery.getOperandList().get(0);
        final SqlSelect newSubQuery =
                new SqlSelect(
                        subQuery.getParserPosition(),
                        keywordList,
                        newSubSelectItems,
                        subQuery.getFrom(),
                        subQuery.getWhere(),
                        subQuery.getGroup(),
                        subQuery.getHaving(),
                        subQuery.getWindowList(),
                        subQuery.getQualify(),
                        subQuery.getOrderList(),
                        subQuery.getOffset(),
                        subQuery.getFetch(),
                        subQuery.getHints(),
                        subQuery.getDistinctOn());
        // Ensure the rewritten sub-query still returns at most one row, because
        // removing the aggregate may otherwise produce multiple rows.
        if (newSubQuery.getFetch() == null) {
            newSubQuery.setFetch(SqlLiteral.createExactNumeric("1", SqlParserPos.ZERO));
        }
        final SqlNode newQuery =
                originalQuery instanceof SqlWith
                        ? new SqlWith(
                                originalQuery.getParserPosition(),
                                ((SqlWith) originalQuery).withList,
                                newSubQuery)
                        : newSubQuery;
        registerQuery(parentScope, null, newQuery, newQuery, null, false);
        validateQuery(newQuery, parentScope, unknownType);
        final SqlNode scalarSubQuery =
                SqlStdOperatorTable.SCALAR_QUERY.createCall(newQuery.getParserPosition(), newQuery);

        final SqlParserPos pos = aggExpr.getParserPosition();
        final SqlNode condition = SqlStdOperatorTable.IS_NOT_NULL.createCall(pos, scalarSubQuery);
        return new SqlCase(
                pos,
                null,
                new SqlNodeList(ImmutableList.of(condition), pos),
                new SqlNodeList(ImmutableList.of(aggExpr), pos),
                SqlLiteral.createNull(pos));
    }

    /**
     * Returns whether an expression contains only references to columns that are outside the
     * current select scope, and can be resolved in the parent scope.
     */
    private boolean referencesOnlyOuterColumns(
            SqlNode node, SqlValidatorScope parentScope, SqlValidatorScope currentScope) {
        // Do not rewrite if the aggregate argument contains a sub-query; the
        // sub-query may reference inner columns, and pulling the aggregate out
        // would change the semantics.
        if (containsSubQuery(node)) {
            return false;
        }
        // ok[0] is cleared if any identifier is not an outer reference;
        // ok[1] is set once at least one outer column is found.
        final boolean[] ok = {true, false};
        node.accept(
                new SqlBasicVisitor<@Nullable Void>() {
                    @Override
                    public @Nullable Void visit(SqlIdentifier id) {
                        if (!isOuterReference(currentScope, id)) {
                            ok[0] = false;
                            return null;
                        }
                        // The identifier must be resolvable in the parent scope; otherwise it
                        // references an intermediate scope, not the immediate enclosing query.
                        try {
                            parentScope.fullyQualify(id);
                            ok[1] = true;
                        } catch (CalciteException e) {
                            ok[0] = false;
                        }
                        return null;
                    }
                });
        return ok[0] && ok[1];
    }

    /** Returns whether an expression contains a sub-query. */
    private static boolean containsSubQuery(SqlNode node) {
        final boolean[] found = {false};
        node.accept(
                new SqlBasicVisitor<@Nullable Void>() {
                    @Override
                    public @Nullable Void visit(SqlCall call) {
                        if (call.getKind().belongsTo(SqlKind.QUERY)) {
                            found[0] = true;
                            return null;
                        }
                        return super.visit(call);
                    }
                });
        return found[0];
    }

    /** Returns whether an identifier resolves to a scope which is not the supplied one. */
    private boolean isOuterReference(SqlValidatorScope scope, SqlIdentifier id) {
        final SqlQualified fqId = scope.fullyQualify(id);
        if (fqId.prefixLength <= 0) {
            return false;
        }
        final SqlValidatorScope.ResolvedImpl resolved = new SqlValidatorScope.ResolvedImpl();
        scope.resolve(fqId.prefix(), catalogReader.nameMatcher(), false, resolved);
        return resolved.count() == 1 && !resolved.only().scope.isWithin(scope);
    }

    /**
     * Validates an expression.
     *
     * @param expr Expression
     * @param scope Scope in which expression occurs
     */
    private void validateExpr(SqlNode expr, SqlValidatorScope scope) {
        if (expr instanceof SqlCall) {
            final SqlOperator op = ((SqlCall) expr).getOperator();
            if (op.isAggregator() && op.requiresOver()) {
                throw newValidationError(expr, RESOURCE.absentOverClause(op.getName()));
            }
            if (op instanceof SqlTableFunction) {
                throw RESOURCE.cannotCallTableFunctionHere(op.getName()).ex();
            }
        }

        // Unless 'naked measures' are enabled, a non-aggregate query cannot
        // reference measure columns. (An aggregate query can use them as
        // argument to the AGGREGATE function.)
        if (!config.nakedMeasuresInNonAggregateQuery()
                && !(scope instanceof AggregatingScope)
                && scope.isMeasureRef(expr)) {
            throw newValidationError(expr, RESOURCE.measureMustBeInAggregateQuery());
        }

        if (SqlValidatorUtil.isMeasure(expr) && scope instanceof SelectScope) {
            scope = getMeasureScope(((SelectScope) scope).getNode());
        }

        // Call on the expression to validate itself.
        expr.validateExpr(this, scope);

        // Perform any validation specific to the scope. For example, an
        // aggregating scope requires that expressions are valid aggregations.
        scope.validateExpr(expr);

        // Sub-queries used as expressions cannot forward must-filter
        // requirements to the enclosing query; enforce them here (fail-closed).
        validateSubQueriesFilterRequirement(expr);
    }

    /**
     * Validates that the sub-queries inside an expression have no pending "must-filter"
     * obligations.
     *
     * @param expr Expression, possibly containing sub-queries
     */
    void validateSubQueriesFilterRequirement(SqlNode expr) {
        expr.accept(
                new SqlBasicVisitor<@Nullable Void>() {
                    @Override
                    public @Nullable Void visit(SqlCall call) {
                        if (call.getKind().belongsTo(SqlKind.QUERY)) {
                            final SqlValidatorNamespace ns = getNamespace(call);
                            if (ns != null) {
                                checkFilterRequirementSatisfied(ns, call);
                                return null;
                            }
                        }
                        return super.visit(call);
                    }
                });
    }

    /**
     * Processes SubQuery found in Select list. Checks that is actually Scalar sub-query and makes
     * proper entries in each of the 3 lists used to create the final rowType entry.
     *
     * @param parentSelect base SqlSelect item
     * @param selectItem child SqlSelect from select list
     * @param expandedSelectItems Select items after processing
     * @param aliasList built from user or system values
     * @param fieldList Built up entries for each select list entry
     */
    private void handleScalarSubQuery(
            SqlSelect parentSelect,
            SqlSelect selectItem,
            List<SqlNode> expandedSelectItems,
            Set<String> aliasList,
            PairList<String, RelDataType> fieldList) {
        // A scalar sub-query only has one output column.
        if (1 != SqlNonNullableAccessors.getSelectList(selectItem).size()) {
            throw newValidationError(selectItem, RESOURCE.onlyScalarSubQueryAllowed());
        }

        // No expansion in this routine just append to list.
        expandedSelectItems.add(selectItem);

        // Get or generate alias and add to list.
        final String alias = SqlValidatorUtil.alias(selectItem, aliasList.size());
        aliasList.add(alias);

        final SelectScope scope = (SelectScope) getWhereScope(parentSelect);
        final RelDataType type = deriveType(scope, selectItem);
        setValidatedNodeType(selectItem, type);

        // We do not want to pass on the RelRecordType returned
        // by the sub-query.  Just the type of the single expression
        // in the sub-query select list.
        assert type instanceof RelRecordType;
        RelRecordType rec = (RelRecordType) type;

        RelDataType nodeType = rec.getFieldList().get(0).getType();
        nodeType = typeFactory.createTypeWithNullability(nodeType, true);
        fieldList.add(alias, nodeType);
    }

    /**
     * Derives a row-type for INSERT and UPDATE operations.
     *
     * @param table Target table for INSERT/UPDATE
     * @param targetColumnList List of target columns, or null if not specified
     * @param append Whether to append fields to those in <code>
     *                         baseRowType</code>
     * @param targetTableAlias Target table alias, or null if not specified
     * @return Rowtype
     */
    protected RelDataType createTargetRowType(
            SqlValidatorTable table,
            @Nullable SqlNodeList targetColumnList,
            boolean append,
            @Nullable SqlIdentifier targetTableAlias) {
        RelDataType baseRowType = table.getRowType();
        if (targetColumnList == null) {
            return baseRowType;
        }
        List<RelDataTypeField> targetFields = baseRowType.getFieldList();
        final PairList<String, RelDataType> fields = PairList.of();
        if (append) {
            for (RelDataTypeField targetField : targetFields) {
                fields.add(SqlUtil.deriveAliasFromOrdinal(fields.size()), targetField.getType());
            }
        }
        final Set<Integer> assignedFields = new HashSet<>();
        final RelOptTable relOptTable = table instanceof RelOptTable ? ((RelOptTable) table) : null;
        for (SqlNode node : targetColumnList) {
            SqlIdentifier id = (SqlIdentifier) node;
            if (!id.isSimple() && targetTableAlias != null) {
                // checks that target column identifiers are prefixed with the target
                // table alias
                SqlIdentifier prefixId = id.skipLast(1);
                if (!prefixId.toString().equals(targetTableAlias.toString())) {
                    throw newValidationError(
                            prefixId, RESOURCE.unknownIdentifier(prefixId.toString()));
                }
            }
            RelDataTypeField targetField =
                    SqlValidatorUtil.getTargetField(
                            baseRowType, typeFactory, id, catalogReader, relOptTable);
            if (targetField == null) {
                throw newValidationError(id, RESOURCE.unknownTargetColumn(id.toString()));
            }
            if (!assignedFields.add(targetField.getIndex())) {
                throw newValidationError(id, RESOURCE.duplicateTargetColumn(targetField.getName()));
            }
            fields.add(targetField);
        }
        return typeFactory.createStructType(fields);
    }

    /**
     * Throws if {@code source}, the read side of a DML statement, has outstanding filter
     * requirements.
     */
    private void validateDmlSourceFilterRequirement(SqlNode source) {
        checkFilterRequirementSatisfied(getNamespaceOrThrow(source), source);
    }

    @Override
    public void validateInsert(SqlInsert insert) {
        final SqlValidatorNamespace targetNamespace = getNamespaceOrThrow(insert);
        validateNamespace(targetNamespace, unknownType);
        final RelOptTable relOptTable =
                SqlValidatorUtil.getRelOptTable(
                        targetNamespace,
                        catalogReader.unwrap(Prepare.CatalogReader.class),
                        null,
                        null);
        final SqlValidatorTable table =
                relOptTable == null
                        ? getTable(targetNamespace)
                        : relOptTable.unwrapOrThrow(SqlValidatorTable.class);

        // INSERT has an optional column name list.  If present then
        // reduce the rowtype to the columns specified.  If not present
        // then the entire target rowtype is used.
        final RelDataType targetRowType =
                createTargetRowType(table, insert.getTargetColumnList(), false, null);

        final SqlNode source = insert.getSource();
        if (source instanceof SqlSelect) {
            final SqlSelect sqlSelect = (SqlSelect) source;
            validateSelect(sqlSelect, targetRowType);
        } else {
            final SqlValidatorScope scope = scopes.get(source);
            requireNonNull(scope, "scope");
            validateQuery(source, scope, targetRowType);
        }

        validateDmlSourceFilterRequirement(source);

        // REVIEW jvs 4-Dec-2008: In FRG-365, this namespace row type is
        // discarding the type inferred by inferUnknownTypes (which was invoked
        // from validateSelect above).  It would be better if that information
        // were used here so that we never saw any untyped nulls during
        // checkTypeAssignment.
        final RelDataType sourceRowType = getNamespaceOrThrow(source).getRowType();
        final RelDataType logicalTargetRowType = getLogicalTargetRowType(targetRowType, insert);
        setValidatedNodeType(insert, logicalTargetRowType);
        final RelDataType logicalSourceRowType = getLogicalSourceRowType(sourceRowType, insert);

        final List<ColumnStrategy> strategies =
                table.unwrapOrThrow(RelOptTable.class).getColumnStrategies();

        final RelDataType realTargetRowType =
                typeFactory.createStructType(
                        logicalTargetRowType.getFieldList().stream()
                                .filter(f -> strategies.get(f.getIndex()).canInsertInto())
                                .collect(Collectors.toList()));

        final RelDataType targetRowTypeToValidate =
                logicalSourceRowType.getFieldCount() == logicalTargetRowType.getFieldCount()
                        ? logicalTargetRowType
                        : realTargetRowType;

        checkFieldCount(
                insert.getTargetTable(),
                table,
                strategies,
                targetRowTypeToValidate,
                realTargetRowType,
                source,
                logicalSourceRowType,
                logicalTargetRowType);

        checkTypeAssignment(
                scopes.get(source), table, logicalSourceRowType, targetRowTypeToValidate, insert);

        checkConstraint(table, source, logicalTargetRowType);

        validateAccess(insert.getTargetTable(), table, SqlAccessEnum.INSERT);

        // Refresh the insert row type to keep sync with source.
        setValidatedNodeType(insert, targetRowTypeToValidate);
    }

    /**
     * Validates insert values against the constraint of a modifiable view.
     *
     * @param validatorTable Table that may wrap a ModifiableViewTable
     * @param source The values being inserted
     * @param targetRowType The target type for the view
     */
    private void checkConstraint(
            SqlValidatorTable validatorTable, SqlNode source, RelDataType targetRowType) {
        final ModifiableViewTable modifiableViewTable =
                validatorTable.unwrap(ModifiableViewTable.class);
        if (modifiableViewTable != null && source instanceof SqlCall) {
            final Table table = modifiableViewTable.getTable();
            final RelDataType tableRowType = table.getRowType(typeFactory);
            final List<RelDataTypeField> tableFields = tableRowType.getFieldList();

            // Get the mapping from column indexes of the underlying table
            // to the target columns and view constraints.
            final Map<Integer, RelDataTypeField> tableIndexToTargetField =
                    SqlValidatorUtil.getIndexToFieldMap(tableFields, targetRowType);
            final Map<Integer, RexNode> projectMap =
                    RelOptUtil.getColumnConstraints(
                            modifiableViewTable, targetRowType, typeFactory);

            // Determine columns (indexed to the underlying table) that need
            // to be validated against the view constraint.
            @SuppressWarnings("RedundantCast")
            final ImmutableBitSet targetColumns =
                    ImmutableBitSet.of((Iterable<Integer>) tableIndexToTargetField.keySet());
            @SuppressWarnings("RedundantCast")
            final ImmutableBitSet constrainedColumns =
                    ImmutableBitSet.of((Iterable<Integer>) projectMap.keySet());
            List<Integer> constrainedTargetColumns =
                    targetColumns.intersect(constrainedColumns).asList();

            // Validate insert values against the view constraint.
            final List<SqlNode> values = ((SqlCall) source).getOperandList();
            for (final int colIndex : constrainedTargetColumns) {
                final String colName = tableFields.get(colIndex).getName();
                final RelDataTypeField targetField =
                        requireNonNull(tableIndexToTargetField.get(colIndex));
                for (SqlNode row : values) {
                    final SqlCall call = (SqlCall) row;
                    final SqlNode sourceValue = call.operand(targetField.getIndex());
                    final ValidationError validationError =
                            new ValidationError(
                                    sourceValue,
                                    RESOURCE.viewConstraintNotSatisfied(
                                            colName, Util.last(validatorTable.getQualifiedName())));
                    RelOptUtil.validateValueAgainstConstraint(
                            sourceValue, castNonNull(projectMap.get(colIndex)), validationError);
                }
            }
        }
    }

    /**
     * Validates updates against the constraint of a modifiable view.
     *
     * @param validatorTable A {@link SqlValidatorTable} that may wrap a ModifiableViewTable
     * @param update The UPDATE parse tree node
     * @param targetRowType The target type
     */
    private void checkConstraint(
            SqlValidatorTable validatorTable, SqlUpdate update, RelDataType targetRowType) {
        final ModifiableViewTable modifiableViewTable =
                validatorTable.unwrap(ModifiableViewTable.class);
        if (modifiableViewTable != null) {
            final Table table = modifiableViewTable.getTable();
            final RelDataType tableRowType = table.getRowType(typeFactory);

            final Map<Integer, RexNode> projectMap =
                    RelOptUtil.getColumnConstraints(
                            modifiableViewTable, targetRowType, typeFactory);
            final Map<String, Integer> nameToIndex =
                    SqlValidatorUtil.mapNameToIndex(tableRowType.getFieldList());

            // Validate update values against the view constraint.
            final List<String> targetNames =
                    SqlIdentifier.simpleNames(update.getTargetColumnList());
            final List<SqlNode> sources = update.getSourceExpressionList();
            Pair.forEach(
                    targetNames,
                    sources,
                    (columnName, expr) -> {
                        final Integer columnIndex = nameToIndex.get(columnName);
                        if (projectMap.containsKey(columnIndex)) {
                            final RexNode columnConstraint = projectMap.get(columnIndex);
                            final ValidationError validationError =
                                    new ValidationError(
                                            expr,
                                            RESOURCE.viewConstraintNotSatisfied(
                                                    columnName,
                                                    Util.last(validatorTable.getQualifiedName())));
                            RelOptUtil.validateValueAgainstConstraint(
                                    expr, columnConstraint, validationError);
                        }
                    });
        }
    }

    /**
     * Check the field count of sql insert source and target node row type.
     *
     * @param node target table sql identifier
     * @param table target table
     * @param strategies column strategies of target table
     * @param targetRowTypeToValidate row type to validate mainly for column strategies
     * @param realTargetRowType target table row type exclusive virtual columns
     * @param source source node
     * @param logicalSourceRowType source node row type
     * @param logicalTargetRowType logical target row type, contains only target columns if they are
     *     specified or if the sql dialect allows subset insert, make a subset of fields(start from
     *     the left first field) whose length is equals with the source row type fields number
     */
    private void checkFieldCount(
            SqlNode node,
            SqlValidatorTable table,
            List<ColumnStrategy> strategies,
            RelDataType targetRowTypeToValidate,
            RelDataType realTargetRowType,
            SqlNode source,
            RelDataType logicalSourceRowType,
            RelDataType logicalTargetRowType) {
        final int sourceFieldCount = logicalSourceRowType.getFieldCount();
        final int targetFieldCount = logicalTargetRowType.getFieldCount();
        final int targetRealFieldCount = realTargetRowType.getFieldCount();
        if (sourceFieldCount != targetFieldCount && sourceFieldCount != targetRealFieldCount) {
            // Allows the source row fields count to be equal with either
            // the logical or the real(excludes columns that can not insert into)
            // target row fields count.
            throw newValidationError(
                    node, RESOURCE.unmatchInsertColumn(targetFieldCount, sourceFieldCount));
        }
        // Ensure that non-nullable fields are targeted.
        for (final RelDataTypeField field : table.getRowType().getFieldList()) {
            final RelDataTypeField targetField =
                    targetRowTypeToValidate.getField(field.getName(), true, false);
            switch (strategies.get(field.getIndex())) {
                case NOT_NULLABLE:
                    assert !field.getType().isNullable();
                    if (targetField == null) {
                        throw newValidationError(node, RESOURCE.columnNotNullable(field.getName()));
                    }
                    break;
                case NULLABLE:
                    assert field.getType().isNullable();
                    break;
                case VIRTUAL:
                case STORED:
                    if (targetField != null
                            && !isValuesWithDefault(source, targetField.getIndex())) {
                        throw newValidationError(
                                node, RESOURCE.insertIntoAlwaysGenerated(field.getName()));
                    }
                    break;
                default:
                    break;
            }
        }
    }

    /** Returns whether a query uses {@code DEFAULT} to populate a given column. */
    private static boolean isValuesWithDefault(SqlNode source, int column) {
        switch (source.getKind()) {
            case VALUES:
                for (SqlNode operand : ((SqlCall) source).getOperandList()) {
                    if (!isRowWithDefault(operand, column)) {
                        return false;
                    }
                }
                return true;
            default:
                break;
        }
        return false;
    }

    private static boolean isRowWithDefault(SqlNode operand, int column) {
        switch (operand.getKind()) {
            case ROW:
                final SqlCall row = (SqlCall) operand;
                return row.getOperandList().size() >= column
                        && row.getOperandList().get(column).getKind() == SqlKind.DEFAULT;
            default:
                break;
        }
        return false;
    }

    protected RelDataType getLogicalTargetRowType(RelDataType targetRowType, SqlInsert insert) {
        if (insert.getTargetColumnList() == null
                && this.config.conformance().isInsertSubsetColumnsAllowed()) {
            // Target an implicit subset of columns.
            final SqlNode source = insert.getSource();
            final RelDataType sourceRowType = getNamespaceOrThrow(source).getRowType();
            final RelDataType logicalSourceRowType = getLogicalSourceRowType(sourceRowType, insert);
            final RelDataType implicitTargetRowType =
                    typeFactory.createStructType(
                            targetRowType
                                    .getFieldList()
                                    .subList(0, logicalSourceRowType.getFieldCount()));
            final SqlValidatorNamespace targetNamespace = getNamespaceOrThrow(insert);
            validateNamespace(targetNamespace, implicitTargetRowType);
            return implicitTargetRowType;
        } else {
            // Either the set of columns are explicitly targeted, or target the full
            // set of columns.
            return targetRowType;
        }
    }

    protected RelDataType getLogicalSourceRowType(RelDataType sourceRowType, SqlInsert insert) {
        return sourceRowType;
    }

    /**
     * Checks the type assignment of an INSERT or UPDATE query.
     *
     * <p>Skip the virtual columns(can not insert into) type assignment check if the source fields
     * count equals with the real target table fields count, see how #checkFieldCount was used.
     *
     * @param sourceScope Scope of query source which is used to infer node type
     * @param table Target table
     * @param sourceRowType Source row type
     * @param targetRowType Target row type, it should either contain all the virtual columns (can
     *     not insert into) or exclude all the virtual columns
     * @param query The query
     */
    protected void checkTypeAssignment(
            @Nullable SqlValidatorScope sourceScope,
            SqlValidatorTable table,
            RelDataType sourceRowType,
            RelDataType targetRowType,
            final SqlNode query) {
        // NOTE jvs 23-Feb-2006: subclasses may allow for extra targets
        // representing system-maintained columns, so stop after all sources
        // matched
        boolean isUpdateModifiableViewTable = false;
        if (query instanceof SqlUpdate) {
            isUpdateModifiableViewTable = table.unwrap(ModifiableViewTable.class) != null;
        }
        if (SqlTypeUtil.equalAsStructSansNullability(
                typeFactory, sourceRowType, targetRowType, null)) {
            // Returns early if source and target row type equals sans nullability.
            return;
        }
        if (config.typeCoercionEnabled() && !isUpdateModifiableViewTable) {
            // Try type coercion first if implicit type coercion is allowed.
            boolean coerced =
                    typeCoercion.querySourceCoercion(
                            sourceScope, sourceRowType, targetRowType, query);
            if (coerced) {
                return;
            }
        }

        // Fall back to default behavior: compare the type families.
        List<RelDataTypeField> sourceFields = sourceRowType.getFieldList();
        List<RelDataTypeField> targetFields = targetRowType.getFieldList();
        final int sourceCount = sourceFields.size();
        for (int i = 0; i < sourceCount; ++i) {
            RelDataType sourceType = sourceFields.get(i).getType();
            RelDataType targetType = targetFields.get(i).getType();
            if (!SqlTypeUtil.canAssignFrom(targetType, sourceType)) {
                SqlNode node = getNthExpr(query, i, sourceCount);
                if (node instanceof SqlDynamicParam) {
                    continue;
                }
                String targetTypeString;
                String sourceTypeString;
                if (SqlTypeUtil.areCharacterSetsMismatched(sourceType, targetType)) {
                    sourceTypeString = sourceType.getFullTypeString();
                    targetTypeString = targetType.getFullTypeString();
                } else {
                    sourceTypeString = sourceType.toString();
                    targetTypeString = targetType.toString();
                }
                throw newValidationError(
                        node,
                        RESOURCE.typeNotAssignable(
                                targetFields.get(i).getName(), targetTypeString,
                                sourceFields.get(i).getName(), sourceTypeString));
            }
        }
    }

    /**
     * Locates the n'th expression in an INSERT or UPDATE query.
     *
     * @param query Query
     * @param ordinal Ordinal of expression
     * @param sourceCount Number of expressions
     * @return Ordinal'th expression, never null
     */
    private static SqlNode getNthExpr(SqlNode query, int ordinal, int sourceCount) {
        if (query instanceof SqlInsert) {
            SqlInsert insert = (SqlInsert) query;
            if (insert.getTargetColumnList() != null) {
                return insert.getTargetColumnList().get(ordinal);
            } else {
                return getNthExpr(insert.getSource(), ordinal, sourceCount);
            }
        } else if (query instanceof SqlUpdate) {
            SqlUpdate update = (SqlUpdate) query;
            final SqlNodeList sourceExpressionList = update.getSourceExpressionList();
            if (sourceExpressionList != null) {
                // SET expressions occupy the last positions of the row type.
                final int exprOrdinal = ordinal - (sourceCount - sourceExpressionList.size());
                if (exprOrdinal < 0 || exprOrdinal >= sourceExpressionList.size()) {
                    return query; // give up
                }
                return sourceExpressionList.get(exprOrdinal);
            } else {
                return getNthExpr(
                        SqlNonNullableAccessors.getSourceSelect(update), ordinal, sourceCount);
            }
        } else if (query instanceof SqlSelect) {
            SqlSelect select = (SqlSelect) query;
            SqlNodeList selectList = SqlNonNullableAccessors.getSelectList(select);
            if (selectList.size() == sourceCount) {
                return selectList.get(ordinal);
            } else {
                return query; // give up
            }
        } else {
            return query; // give up
        }
    }

    @Override
    public void validateDelete(SqlDelete call) {
        final SqlSelect sqlSelect = SqlNonNullableAccessors.getSourceSelect(call);
        validateSelect(sqlSelect, unknownType);
        validateDmlSourceFilterRequirement(sqlSelect);

        final SqlValidatorNamespace targetNamespace = getNamespaceOrThrow(call);
        validateNamespace(targetNamespace, unknownType);
        final SqlValidatorTable table = targetNamespace.getTable();

        validateAccess(call.getTargetTable(), table, SqlAccessEnum.DELETE);
    }

    @Override
    public void validateUpdate(SqlUpdate call) {
        final SqlValidatorNamespace targetNamespace = getNamespaceOrThrow(call);
        validateNamespace(targetNamespace, unknownType);
        final RelOptTable relOptTable =
                SqlValidatorUtil.getRelOptTable(
                        targetNamespace,
                        castNonNull(catalogReader.unwrap(Prepare.CatalogReader.class)),
                        null,
                        null);
        final SqlValidatorTable table =
                relOptTable == null
                        ? getTable(targetNamespace)
                        : relOptTable.unwrapOrThrow(SqlValidatorTable.class);

        final RelDataType targetRowType =
                createTargetRowType(table, call.getTargetColumnList(), true, call.getAlias());

        final SqlSelect select = SqlNonNullableAccessors.getSourceSelect(call);
        validateSelect(select, targetRowType);
        validateDmlSourceFilterRequirement(select);

        final RelDataType sourceRowType = getValidatedNodeType(select);
        checkTypeAssignment(scopes.get(select), table, sourceRowType, targetRowType, call);

        // Set validated sourceExpressionList from the source select.
        // The last elements of sourceSelect are the expression list.
        List<SqlNode> sourceExpressionList =
                Util.last(select.getSelectList(), call.getSourceExpressionList().size());
        call.setOperand(
                2,
                SqlUtil.stripListAs(
                        new SqlNodeList(
                                sourceExpressionList,
                                call.getSourceExpressionList().getParserPosition())));
        checkConstraint(table, call, targetRowType);

        validateAccess(call.getTargetTable(), table, SqlAccessEnum.UPDATE);
    }

    @Override
    public void validateMerge(SqlMerge call) {
        SqlSelect sqlSelect = SqlNonNullableAccessors.getSourceSelect(call);
        // REVIEW zfong 5/25/06 - Does an actual type have to be passed into
        // validateSelect()?

        // REVIEW jvs 6-June-2006:  In general, passing unknownType like
        // this means we won't be able to correctly infer the types
        // for dynamic parameter markers (SET x = ?).  But
        // maybe validateUpdate and validateInsert below will do
        // the job?

        // REVIEW ksecretan 15-July-2011: They didn't get a chance to
        // since validateSelect() would bail.
        // Let's use the update/insert targetRowType when available.
        IdentifierNamespace targetNamespace =
                (IdentifierNamespace) getNamespaceOrThrow(call.getTargetTable());
        validateNamespace(targetNamespace, unknownType);

        SqlValidatorTable table = targetNamespace.getTable();
        validateAccess(call.getTargetTable(), table, SqlAccessEnum.UPDATE);

        RelDataType targetRowType = unknownType;

        SqlUpdate updateCall = call.getUpdateCall();
        if (updateCall != null) {
            requireNonNull(table, () -> "ns.getTable() for " + targetNamespace);
            targetRowType =
                    createTargetRowType(
                            table, updateCall.getTargetColumnList(), true, call.getAlias());
        }
        SqlInsert insertCall = call.getInsertCall();
        if (insertCall != null) {
            requireNonNull(table, () -> "ns.getTable() for " + targetNamespace);
            targetRowType =
                    createTargetRowType(table, insertCall.getTargetColumnList(), false, null);
        }

        validateSelect(sqlSelect, targetRowType);
        validateDmlSourceFilterRequirement(sqlSelect);

        SqlUpdate updateCallAfterValidate = call.getUpdateCall();
        if (updateCallAfterValidate != null) {
            validateUpdate(updateCallAfterValidate);
        }
        SqlInsert insertCallAfterValidate = call.getInsertCall();
        if (insertCallAfterValidate != null) {
            validateInsert(insertCallAfterValidate);
            // Throw if select list contains NULL literal and target is NOT NULL
            if (insertCallAfterValidate.getSource() instanceof SqlSelect) {
                final SqlSelect sourceSelect = (SqlSelect) insertCallAfterValidate.getSource();
                final SqlNodeList sourceSelectList = sourceSelect.getSelectList();
                for (int i = 0; i < sourceSelectList.size(); i++) {
                    final RelDataTypeField targetField = targetRowType.getFieldList().get(i);
                    final SqlNode selectItem = sourceSelect.getSelectList().get(i);
                    if (!targetField.getType().isNullable()
                            && SqlUtil.isNullLiteral(selectItem, true)) {
                        throw newValidationError(
                                selectItem, RESOURCE.columnNotNullable(targetField.getName()));
                    }
                }
            }
        }
    }

    /**
     * Validates access to a table.
     *
     * @param table Table
     * @param requiredAccess Access requested on table
     */
    private void validateAccess(
            SqlNode node, @Nullable SqlValidatorTable table, SqlAccessEnum requiredAccess) {
        if (table != null) {
            SqlAccessType access = table.getAllowedAccess();
            if (!access.allowsAccess(requiredAccess)) {
                throw newValidationError(
                        node,
                        RESOURCE.accessNotAllowed(
                                requiredAccess.name(), table.getQualifiedName().toString()));
            }
        }
    }

    /**
     * Validates snapshot to a table.
     *
     * @param node The node to validate
     * @param scope Validator scope to derive type
     * @param ns The namespace to lookup table
     */
    private void validateSnapshot(
            SqlNode node, @Nullable SqlValidatorScope scope, SqlValidatorNamespace ns) {
        if (node.getKind() == SqlKind.SNAPSHOT) {
            SqlSnapshot snapshot = (SqlSnapshot) node;
            SqlNode period = snapshot.getPeriod();
            RelDataType dataType = deriveType(requireNonNull(scope, "scope"), period);
            if (!SqlTypeUtil.isTimestamp(dataType)) {
                throw newValidationError(
                        period,
                        Static.RESOURCE.illegalExpressionForTemporal(
                                dataType.getSqlTypeName().getName()));
            }
            if (ns instanceof IdentifierNamespace && ns.resolve() instanceof WithItemNamespace) {
                // If the snapshot is used over a CTE, then we don't have a concrete underlying
                // table to operate on. This will be rechecked later in the planner rules.
                return;
            }
            SqlValidatorTable table = getTable(ns);
            if (!table.isTemporal()) {
                List<String> qualifiedName = table.getQualifiedName();
                String tableName = qualifiedName.get(qualifiedName.size() - 1);
                throw newValidationError(
                        snapshot.getTableRef(), Static.RESOURCE.notTemporalTable(tableName));
            }
        }
    }

    /**
     * Validates a VALUES clause.
     *
     * @param node Values clause
     * @param targetRowType Row type which expression must conform to
     * @param scope Scope within which clause occurs
     */
    protected void validateValues(
            SqlCall node, RelDataType targetRowType, final SqlValidatorScope scope) {
        assert node.getKind() == SqlKind.VALUES;

        final List<SqlNode> operands = node.getOperandList();
        for (SqlNode operand : operands) {
            if (!(operand.getKind() == SqlKind.ROW)) {
                throw Util.needToImplement("Values function where operands are scalars");
            }

            SqlCall rowConstructor = (SqlCall) operand;
            if (this.config.conformance().isInsertSubsetColumnsAllowed()
                    && targetRowType.isStruct()
                    && rowConstructor.operandCount() < targetRowType.getFieldCount()) {
                targetRowType =
                        typeFactory.createStructType(
                                targetRowType
                                        .getFieldList()
                                        .subList(0, rowConstructor.operandCount()));
            } else if (targetRowType.isStruct()
                    && rowConstructor.operandCount() != targetRowType.getFieldCount()) {
                return;
            }

            inferUnknownTypes(targetRowType, scope, rowConstructor);

            if (targetRowType.isStruct()) {
                for (Pair<SqlNode, RelDataTypeField> pair :
                        Pair.zip(rowConstructor.getOperandList(), targetRowType.getFieldList())) {
                    if (!pair.right.getType().isNullable()
                            && SqlUtil.isNullLiteral(pair.left, false)) {
                        throw newValidationError(
                                node, RESOURCE.columnNotNullable(pair.right.getName()));
                    }
                }
            }
        }

        for (SqlNode operand : operands) {
            operand.validate(this, scope);
            validateSubQueriesFilterRequirement(operand);
        }

        // validate that all row types have the same number of columns
        //  and that expressions in each column are compatible.
        // A values expression is turned into something that looks like
        // ROW(type00, type01,...), ROW(type11,...),...
        final int rowCount = operands.size();
        if (rowCount >= 2) {
            SqlCall firstRow = (SqlCall) operands.get(0);
            final int columnCount = firstRow.operandCount();

            // 1. check that all rows have the same cols length
            for (SqlNode operand : operands) {
                SqlCall thisRow = (SqlCall) operand;
                if (columnCount != thisRow.operandCount()) {
                    throw newValidationError(
                            node,
                            RESOURCE.incompatibleValueType(SqlStdOperatorTable.VALUES.getName()));
                }
            }

            // 2. check if types at i:th position in each row are compatible
            for (int col = 0; col < columnCount; col++) {
                final int c = col;
                final RelDataType type =
                        typeFactory.leastRestrictive(
                                new AbstractList<RelDataType>() {
                                    @Override
                                    public RelDataType get(int row) {
                                        SqlCall thisRow = (SqlCall) operands.get(row);
                                        return deriveType(scope, thisRow.operand(c));
                                    }

                                    @Override
                                    public int size() {
                                        return rowCount;
                                    }
                                });

                if (null == type) {
                    throw newValidationError(
                            node,
                            RESOURCE.incompatibleValueType(SqlStdOperatorTable.VALUES.getName()));
                }
            }
        }
    }

    @Override
    public void validateDataType(SqlDataTypeSpec dataType) {}

    @Override
    public void validateDynamicParam(SqlDynamicParam dynamicParam) {}

    /**
     * Throws a validator exception with access to the validator context. The exception is
     * determined when an instance is created.
     */
    private class ValidationError implements Supplier<CalciteContextException> {
        private final SqlNode sqlNode;
        private final Resources.ExInst<SqlValidatorException> validatorException;

        ValidationError(
                SqlNode sqlNode, Resources.ExInst<SqlValidatorException> validatorException) {
            this.sqlNode = sqlNode;
            this.validatorException = validatorException;
        }

        @Override
        public CalciteContextException get() {
            return newValidationError(sqlNode, validatorException);
        }
    }

    /**
     * Throws a validator exception with access to the validator context. The exception is
     * determined when the function is applied.
     */
    class ValidationErrorFunction
            implements BiFunction<
                    SqlNode, Resources.ExInst<SqlValidatorException>, CalciteContextException> {
        @Override
        public CalciteContextException apply(
                SqlNode v0, Resources.ExInst<SqlValidatorException> v1) {
            return newValidationError(v0, v1);
        }
    }

    public ValidationErrorFunction getValidationErrorFunction() {
        return validationErrorFunction;
    }

    @Override
    public CalciteContextException newValidationError(
            SqlNode node, Resources.ExInst<SqlValidatorException> e) {
        requireNonNull(node, "node");
        final SqlParserPos pos = node.getParserPosition();
        return SqlUtil.newContextException(pos, e);
    }

    protected SqlWindow getWindowByName(SqlIdentifier id, SqlValidatorScope scope) {
        SqlWindow window = null;
        if (id.isSimple()) {
            final String name = id.getSimple();
            window = scope.lookupWindow(name);
        }
        if (window == null) {
            throw newValidationError(id, RESOURCE.windowNotFound(id.toString()));
        }
        return window;
    }

    @Override
    public SqlWindow resolveWindow(SqlNode windowOrRef, SqlValidatorScope scope) {
        SqlWindow window;
        if (windowOrRef instanceof SqlIdentifier) {
            window = getWindowByName((SqlIdentifier) windowOrRef, scope);
        } else {
            window = (SqlWindow) windowOrRef;
        }
        while (true) {
            final SqlIdentifier refId = window.getRefName();
            if (refId == null) {
                break;
            }
            final String refName = refId.getSimple();
            SqlWindow refWindow = scope.lookupWindow(refName);
            if (refWindow == null) {
                throw newValidationError(refId, RESOURCE.windowNotFound(refName));
            }
            window = window.overlay(refWindow, this);
        }

        return window;
    }

    public SqlNode getOriginal(SqlNode expr) {
        SqlNode original = originalExprs.get(expr);
        if (original == null) {
            original = expr;
        }
        return original;
    }

    public void setOriginal(SqlNode expr, SqlNode original) {
        // Don't overwrite the original original.
        originalExprs.putIfAbsent(expr, original);
    }

    @Nullable SqlValidatorNamespace lookupFieldNamespace(RelDataType rowType, String name) {
        final SqlNameMatcher nameMatcher = catalogReader.nameMatcher();
        final RelDataTypeField field = nameMatcher.field(rowType, name);
        if (field == null) {
            return null;
        }
        return new FieldNamespace(this, field.getType());
    }

    @Override
    public boolean isInWindow() {
        return inWindow;
    }

    @Override
    public void validateWindow(
            SqlNode windowOrId,
            SqlValidatorScope scope,
            @Nullable SqlCall call,
            @Nullable SqlNodeList groupOrderList) {
        // Enable nested aggregates with window aggregates (OVER operator)
        inWindow = true;

        final SqlWindow targetWindow;
        switch (windowOrId.getKind()) {
            case IDENTIFIER:
                // Just verify the window exists in this query.  It will validate
                // when the definition is processed
                targetWindow = getWindowByName((SqlIdentifier) windowOrId, scope);
                break;
            case WINDOW:
                targetWindow = (SqlWindow) windowOrId;
                break;
            default:
                throw Util.unexpected(windowOrId.getKind());
        }

        requireNonNull(call, () -> "call is null when validating windowOrId " + windowOrId);
        assert targetWindow.getWindowCall() == null;
        targetWindow.setWindowCall(call);
        targetWindow.validate(this, scope);
        targetWindow.setWindowCall(null);
        if (groupOrderList == null) {
            // A bare "PERCENTILE_CONT(x) WITHIN GROUP (ORDER BY y)" call has already
            // been validated by SqlWithinGroupOperator, so re-validating the naked
            // aggregate here would fail (it needs the WITHIN GROUP sort key to
            // derive its type). Only validate when there is no group order list.
            call.validate(this, scope);
        }

        validateAggregateParams(call, null, null, groupOrderList, scope);

        // Disable nested aggregates post validation
        inWindow = false;
    }

    @Override
    public void validateLambda(SqlLambda lambdaExpr) {
        final SqlLambdaScope scope = (SqlLambdaScope) scopes.get(lambdaExpr);
        requireNonNull(scope, "scope");
        final LambdaNamespace ns =
                requireNonNull(
                        getNamespaceOrThrow(lambdaExpr).unwrap(LambdaNamespace.class),
                        () -> "LambdaNamespace for " + lambdaExpr);

        // Check for duplicate lambda parameter names
        final SqlNameMatcher nameMatcher = catalogReader.nameMatcher();
        final Set<String> seen = nameMatcher.createSet();
        for (SqlNode param : lambdaExpr.getParameters()) {
            final String name = ((SqlIdentifier) param).getSimple();
            if (!seen.add(name)) {
                throw newValidationError(param, RESOURCE.duplicateLambdaParameter(name));
            }
            // Check against enclosing lambda scopes: x -> ... x -> ...
            SqlValidatorScope parentScope = scope.getParent();
            while (parentScope instanceof DelegatingScope) {
                if (parentScope instanceof SqlLambdaScope) {
                    final SqlLambdaScope parentLambda = (SqlLambdaScope) parentScope;
                    if (parentLambda.getParameterTypes().keySet().stream()
                            .anyMatch(p -> nameMatcher.matches(p, name))) {
                        throw newValidationError(param, RESOURCE.duplicateLambdaParameter(name));
                    }
                }
                parentScope = ((DelegatingScope) parentScope).getParent();
            }
        }

        // A lambda body is evaluated for each element, not for a group of rows
        checkLegalInLambda(lambdaExpr.getExpression(), null);

        deriveType(scope, lambdaExpr.getExpression());
        RelDataType type = deriveTypeImpl(scope, lambdaExpr);
        setValidatedNodeType(lambdaExpr, type);
        ns.setType(type);
    }

    @Override
    public void validateMatchRecognize(SqlCall call) {
        final SqlMatchRecognize matchRecognize = (SqlMatchRecognize) call;
        final MatchRecognizeScope scope =
                (MatchRecognizeScope) getMatchRecognizeScope(matchRecognize);

        final MatchRecognizeNamespace ns =
                requireNonNull(
                        getNamespaceOrThrow(call).unwrap(MatchRecognizeNamespace.class),
                        () -> "MatchRecognizeNamespace for " + matchRecognize);
        assert ns.rowType == null;

        // rows per match
        final SqlLiteral rowsPerMatch = matchRecognize.getRowsPerMatch();
        final boolean allRows =
                rowsPerMatch != null
                        && rowsPerMatch.getValue() == SqlMatchRecognize.RowsPerMatchOption.ALL_ROWS;

        final RelDataTypeFactory.Builder typeBuilder = typeFactory.builder();

        // parse PARTITION BY column
        for (SqlNode node : matchRecognize.getPartitionList()) {
            SqlIdentifier identifier = (SqlIdentifier) node;
            identifier.validate(this, scope);
            RelDataType type = deriveType(scope, identifier);
            SqlValidatorUtil.validateGeographyHashKey(this, identifier, type, "PARTITION BY");
            String name = identifier.names.get(1);
            typeBuilder.add(name, type);
        }

        // parse ORDER BY column
        for (SqlNode node : matchRecognize.getOrderList()) {
            node.validate(this, scope);
            SqlValidatorUtil.validateGeographyOrderKey(this, scope, node);
            SqlIdentifier identifier;
            if (node instanceof SqlBasicCall) {
                identifier = ((SqlBasicCall) node).operand(0);
            } else {
                identifier =
                        requireNonNull(
                                (SqlIdentifier) node,
                                () ->
                                        "order by field is null. All fields: "
                                                + matchRecognize.getOrderList());
            }

            if (allRows) {
                RelDataType type = deriveType(scope, identifier);
                String name = identifier.names.get(1);
                if (!typeBuilder.nameExists(name)) {
                    typeBuilder.add(name, type);
                }
            }
        }

        if (allRows) {
            final SqlValidatorNamespace sqlNs = getNamespaceOrThrow(matchRecognize.getTableRef());
            final RelDataType inputDataType = sqlNs.getRowType();
            for (RelDataTypeField fs : inputDataType.getFieldList()) {
                if (!typeBuilder.nameExists(fs.getName())) {
                    typeBuilder.add(fs);
                }
            }
        }

        // retrieve pattern variables used in pattern and subset
        SqlNode pattern = matchRecognize.getPattern();
        PatternVarVisitor visitor = new PatternVarVisitor(scope);
        pattern.accept(visitor);

        SqlLiteral interval = matchRecognize.getInterval();
        if (interval != null) {
            interval.validate(this, scope);
            if (((SqlIntervalLiteral) interval).signum() < 0) {
                String intervalValue = interval.toValue();
                throw newValidationError(
                        interval,
                        RESOURCE.intervalMustBeNonNegative(
                                intervalValue != null ? intervalValue : interval.toString()));
            }
            if (matchRecognize.getOrderList().isEmpty()) {
                throw newValidationError(interval, RESOURCE.cannotUseWithinWithoutOrderBy());
            }

            SqlNode firstOrderByColumn = matchRecognize.getOrderList().get(0);
            SqlIdentifier identifier;
            if (firstOrderByColumn instanceof SqlBasicCall) {
                identifier = ((SqlBasicCall) firstOrderByColumn).operand(0);
            } else {
                identifier =
                        (SqlIdentifier) requireNonNull(firstOrderByColumn, "firstOrderByColumn");
            }
            RelDataType firstOrderByColumnType = deriveType(scope, identifier);
            if (!SqlTypeUtil.isTimestamp(firstOrderByColumnType)) {
                throw newValidationError(interval, RESOURCE.firstColumnOfOrderByMustBeTimestamp());
            }

            SqlNode expand = expand(interval, scope);
            RelDataType type = deriveType(scope, expand);
            setValidatedNodeType(interval, type);
        }

        validateDefinitions(matchRecognize, scope);

        SqlNodeList subsets = matchRecognize.getSubsetList();
        if (!subsets.isEmpty()) {
            for (SqlNode node : subsets) {
                List<SqlNode> operands = ((SqlCall) node).getOperandList();
                String leftString = ((SqlIdentifier) operands.get(0)).getSimple();
                if (scope.getPatternVars().contains(leftString)) {
                    throw newValidationError(
                            operands.get(0), RESOURCE.patternVarAlreadyDefined(leftString));
                }
                scope.addPatternVar(leftString);
                for (SqlNode right : (SqlNodeList) operands.get(1)) {
                    SqlIdentifier id = (SqlIdentifier) right;
                    if (!scope.getPatternVars().contains(id.getSimple())) {
                        throw newValidationError(id, RESOURCE.unknownPattern(id.getSimple()));
                    }
                    scope.addPatternVar(id.getSimple());
                }
            }
        }

        // validate AFTER ... SKIP TO
        final SqlNode skipTo = matchRecognize.getAfter();
        if (skipTo instanceof SqlCall) {
            final SqlCall skipToCall = (SqlCall) skipTo;
            final SqlIdentifier id = skipToCall.operand(0);
            if (!scope.getPatternVars().contains(id.getSimple())) {
                throw newValidationError(id, RESOURCE.unknownPattern(id.getSimple()));
            }
        }

        PairList<String, RelDataType> measureColumns =
                validateMeasure(matchRecognize, scope, allRows);
        measureColumns.forEach(
                (name, type) -> {
                    if (!typeBuilder.nameExists(name)) {
                        typeBuilder.add(name, type);
                    }
                });

        final RelDataType rowType;
        if (matchRecognize.getMeasureList().isEmpty()) {
            rowType = getNamespaceOrThrow(matchRecognize.getTableRef()).getRowType();
        } else {
            rowType = typeBuilder.build();
        }
        ns.setType(rowType);
    }

    private PairList<String, RelDataType> validateMeasure(
            SqlMatchRecognize mr, MatchRecognizeScope scope, boolean allRows) {
        final Set<String> aliases = new HashSet<>();
        final List<SqlNode> sqlNodes = new ArrayList<>();
        final SqlNodeList measures = mr.getMeasureList();
        final PairList<String, RelDataType> fields = PairList.of();

        for (SqlNode measure : measures) {
            assert measure instanceof SqlCall;
            final String alias = SqlValidatorUtil.alias(measure, aliases.size());
            if (!aliases.add(alias)) {
                throw RESOURCE.measureAliasDuplicate(alias).ex();
            }

            SqlNode expand = expand(measure, scope);
            expand = navigationInMeasure(expand, allRows);
            setOriginal(expand, measure);

            inferUnknownTypes(unknownType, scope, expand);
            final RelDataType type = deriveType(scope, expand);
            setValidatedNodeType(measure, type);

            fields.add(alias, type);
            sqlNodes.add(expand);
        }

        SqlNodeList list = new SqlNodeList(sqlNodes, measures.getParserPosition());
        inferUnknownTypes(unknownType, scope, list);

        for (SqlNode node : list) {
            validateExpr(node, scope);
        }

        mr.setOperand(SqlMatchRecognize.OPERAND_MEASURES, list);

        return fields;
    }

    private SqlNode navigationInMeasure(SqlNode node, boolean allRows) {
        final Set<String> prefix = node.accept(new PatternValidator(true));
        Util.discard(prefix);
        final List<SqlNode> ops = ((SqlCall) node).getOperandList();

        final SqlOperator defaultOp =
                allRows ? SqlStdOperatorTable.RUNNING : SqlStdOperatorTable.FINAL;
        final SqlNode op0 = ops.get(0);
        if (!isRunningOrFinal(op0.getKind()) || !allRows && op0.getKind() == SqlKind.RUNNING) {
            SqlNode newNode = defaultOp.createCall(SqlParserPos.ZERO, op0);
            node = SqlStdOperatorTable.AS.createCall(SqlParserPos.ZERO, newNode, ops.get(1));
        }

        node = new NavigationExpander().go(node);
        return node;
    }

    private void validateDefinitions(SqlMatchRecognize mr, MatchRecognizeScope scope) {
        final Set<String> aliases = catalogReader.nameMatcher().createSet();
        for (SqlNode item : mr.getPatternDefList()) {
            final String alias = alias(item);
            if (!aliases.add(alias)) {
                throw newValidationError(item, Static.RESOURCE.patternVarAlreadyDefined(alias));
            }
            scope.addPatternVar(alias);
        }

        final List<SqlNode> sqlNodes = new ArrayList<>();
        for (SqlNode item : mr.getPatternDefList()) {
            final String alias = alias(item);
            SqlNode expand = expand(item, scope);
            expand = navigationInDefine(expand, alias);
            setOriginal(expand, item);

            inferUnknownTypes(booleanType, scope, expand);
            expand.validate(this, scope);

            // In PREV, NEXT, FINAL and LAST, only one pattern variable is allowed.
            // It is already parsed into AS operator, see PatternDefinition in Parser.jj
            sqlNodes.add(expand);

            final RelDataType type = deriveType(scope, expand);
            if (!SqlTypeUtil.inBooleanFamily(type)) {
                throw newValidationError(expand, RESOURCE.condMustBeBoolean("DEFINE"));
            }
            setValidatedNodeType(item, type);
        }

        SqlNodeList list = new SqlNodeList(sqlNodes, mr.getPatternDefList().getParserPosition());
        inferUnknownTypes(unknownType, scope, list);
        for (SqlNode node : list) {
            validateExpr(node, scope);
        }
        mr.setOperand(SqlMatchRecognize.OPERAND_PATTERN_DEFINES, list);
    }

    /** Returns the alias of a "expr AS alias" expression. */
    private static String alias(SqlNode item) {
        assert item instanceof SqlCall;
        assert item.getKind() == SqlKind.AS;
        final SqlIdentifier identifier = ((SqlCall) item).operand(1);
        return identifier.getSimple();
    }

    public void validatePivot(SqlPivot pivot) {
        final PivotScope scope = (PivotScope) getJoinScope(pivot);

        final PivotNamespace ns =
                requireNonNull(
                        getNamespaceOrThrow(pivot).unwrap(PivotNamespace.class),
                        () -> "PivotNamespace for " + pivot);
        assert ns.rowType == null;

        // Given
        //   query PIVOT (agg1 AS a, agg2 AS b, ...
        //   FOR (axis1, ..., axisN)
        //   IN ((v11, ..., v1N) AS label1,
        //       (v21, ..., v2N) AS label2, ...))
        // the type is
        //   k1, ... kN, a_label1, b_label1, ..., a_label2, b_label2, ...
        // where k1, ... kN are columns that are not referenced as an argument to
        // an aggregate or as an axis.

        // Aggregates, e.g. "PIVOT (sum(x) AS sum_x, count(*) AS c)"
        final PairList<@Nullable String, RelDataType> aggNames = PairList.of();
        pivot.forEachAgg(
                (alias, call) -> {
                    call.validate(this, scope);
                    final RelDataType type = deriveType(scope, call);
                    aggNames.add(alias, type);
                    if (!(call instanceof SqlCall)
                            || !(((SqlCall) call).getOperator() instanceof SqlAggFunction)) {
                        throw newValidationError(call, RESOURCE.pivotAggMalformed());
                    }
                });

        // Axes, e.g. "FOR (JOB, DEPTNO)"
        final List<RelDataType> axisTypes = new ArrayList<>();
        final List<SqlIdentifier> axisIdentifiers = new ArrayList<>();
        for (SqlNode axis : pivot.axisList) {
            SqlIdentifier identifier = (SqlIdentifier) axis;
            identifier.validate(this, scope);
            final RelDataType type = deriveType(scope, identifier);
            axisTypes.add(type);
            axisIdentifiers.add(identifier);
        }

        // Columns that have been seen as arguments to aggregates or as axes
        // do not appear in the output.
        final Set<String> columnNames = pivot.usedColumnNames();
        final RelDataTypeFactory.Builder typeBuilder = typeFactory.builder();
        scope.getChild()
                .getRowType()
                .getFieldList()
                .forEach(
                        field -> {
                            if (!columnNames.contains(field.getName())) {
                                typeBuilder.add(field);
                            }
                        });

        // Values, e.g. "IN (('CLERK', 10) AS c10, ('MANAGER, 20) AS m20)"
        pivot.forEachNameValues(
                (alias, nodeList) -> {
                    if (nodeList.size() != axisTypes.size()) {
                        throw newValidationError(
                                nodeList,
                                RESOURCE.pivotValueArityMismatch(
                                        nodeList.size(), axisTypes.size()));
                    }
                    final SqlOperandTypeChecker typeChecker =
                            OperandTypes.COMPARABLE_UNORDERED_COMPARABLE_UNORDERED;
                    Pair.forEach(
                            axisIdentifiers,
                            nodeList,
                            (identifier, subNode) -> {
                                subNode.validate(this, scope);
                                typeChecker.checkOperandTypes(
                                        new SqlCallBinding(
                                                this,
                                                scope,
                                                SqlStdOperatorTable.EQUALS.createCall(
                                                        subNode.getParserPosition(),
                                                        identifier,
                                                        subNode)),
                                        true);
                            });
                    aggNames.forEach(
                            (aggAlias, aggType) ->
                                    typeBuilder.add(
                                            aggAlias == null ? alias : alias + "_" + aggAlias,
                                            aggType));
                });

        final RelDataType rowType = typeBuilder.build();
        ns.setType(rowType);
    }

    public void validateUnpivot(SqlUnpivot unpivot) {
        final UnpivotScope scope = (UnpivotScope) getJoinScope(unpivot);

        final UnpivotNamespace ns =
                requireNonNull(
                        getNamespaceOrThrow(unpivot).unwrap(UnpivotNamespace.class),
                        () -> "UnpivotNamespace for " + unpivot);
        assert ns.rowType == null;

        // Given
        //   query UNPIVOT ((measure1, ..., measureM)
        //   FOR (axis1, ..., axisN)
        //   IN ((c11, ..., c1M) AS (value11, ..., value1N),
        //       (c21, ..., c2M) AS (value21, ..., value2N), ...)
        // the type is
        //   k1, ... kN, axis1, ..., axisN, measure1, ..., measureM
        // where k1, ... kN are columns that are not referenced as an argument to
        // an aggregate or as an axis.

        // First, And make sure that each
        final int measureCount = unpivot.measureList.size();
        final int axisCount = unpivot.axisList.size();
        unpivot.forEachNameValues(
                (nodeList, valueList) -> {
                    // Make sure that each (ci1, ... ciM) list has the same arity as
                    // (measure1, ..., measureM).
                    if (nodeList.size() != measureCount) {
                        throw newValidationError(
                                nodeList,
                                RESOURCE.unpivotValueArityMismatch(nodeList.size(), measureCount));
                    }

                    // Make sure that each (vi1, ... viN) list has the same arity as
                    // (axis1, ..., axisN).
                    if (valueList != null && valueList.size() != axisCount) {
                        throw newValidationError(
                                valueList,
                                RESOURCE.unpivotValueArityMismatch(valueList.size(), axisCount));
                    }

                    // Make sure that each IN expression is a valid column from the input.
                    nodeList.forEach(node -> deriveType(scope, node));
                });

        // What columns from the input are not referenced by a column in the IN
        // list?
        final SqlValidatorNamespace inputNs = requireNonNull(getNamespace(unpivot.query));
        final Set<String> unusedColumnNames = catalogReader.nameMatcher().createSet();
        unusedColumnNames.addAll(inputNs.getRowType().getFieldNames());
        unusedColumnNames.removeAll(unpivot.usedColumnNames());

        // What columns will be present in the output row type?
        final Set<String> columnNames = catalogReader.nameMatcher().createSet();
        columnNames.addAll(unusedColumnNames);

        // Gather the name and type of each measure.
        final PairList<String, RelDataType> measureNameTypes = PairList.of();
        forEach(
                unpivot.measureList,
                (measure, i) -> {
                    final String measureName = ((SqlIdentifier) measure).getSimple();
                    final List<RelDataType> types = new ArrayList<>();
                    final List<SqlNode> nodes = new ArrayList<>();
                    unpivot.forEachNameValues(
                            (nodeList, valueList) -> {
                                final SqlNode alias = nodeList.get(i);
                                nodes.add(alias);
                                types.add(deriveType(scope, alias));
                            });
                    final RelDataType type0 = typeFactory.leastRestrictive(types);
                    if (type0 == null) {
                        throw newValidationError(
                                nodes.get(0), RESOURCE.unpivotCannotDeriveMeasureType(measureName));
                    }
                    final RelDataType type =
                            typeFactory.createTypeWithNullability(
                                    type0, unpivot.includeNulls || unpivot.measureList.size() > 1);
                    setValidatedNodeType(measure, type);
                    if (!columnNames.add(measureName)) {
                        throw newValidationError(measure, RESOURCE.unpivotDuplicate(measureName));
                    }
                    measureNameTypes.add(measureName, type);
                });

        // Gather the name and type of each axis.
        // Consider
        //   FOR (job, deptno)
        //   IN (a AS ('CLERK', 10),
        //       b AS ('ANALYST', 20))
        // There are two axes, (job, deptno), and so each value list ('CLERK', 10),
        // ('ANALYST', 20) must have arity two.
        //
        // The type of 'job' is derived as the least restrictive type of the values
        // ('CLERK', 'ANALYST'), namely VARCHAR(7). The derived type of 'deptno' is
        // the type of values (10, 20), namely INTEGER.
        final PairList<String, RelDataType> axisNameTypes = PairList.of();
        forEach(
                unpivot.axisList,
                (axis, i) -> {
                    final String axisName = ((SqlIdentifier) axis).getSimple();
                    final List<RelDataType> types = new ArrayList<>();
                    unpivot.forEachNameValues(
                            (aliasList, valueList) ->
                                    types.add(
                                            valueList == null
                                                    ? typeFactory.createSqlType(
                                                            SqlTypeName.VARCHAR,
                                                            SqlUnpivot.aliasValue(aliasList)
                                                                    .length())
                                                    : deriveType(scope, valueList.get(i))));
                    final RelDataType type = typeFactory.leastRestrictive(types);
                    if (type == null) {
                        throw newValidationError(
                                axis, RESOURCE.unpivotCannotDeriveAxisType(axisName));
                    }
                    setValidatedNodeType(axis, type);
                    if (!columnNames.add(axisName)) {
                        throw newValidationError(axis, RESOURCE.unpivotDuplicate(axisName));
                    }
                    axisNameTypes.add(axisName, type);
                });

        // Columns that have been seen as arguments to aggregates or as axes
        // do not appear in the output.
        final RelDataTypeFactory.Builder typeBuilder = typeFactory.builder();
        scope.getChild()
                .getRowType()
                .getFieldList()
                .forEach(
                        field -> {
                            if (unusedColumnNames.contains(field.getName())) {
                                typeBuilder.add(field);
                            }
                        });
        typeBuilder.addAll(axisNameTypes);
        typeBuilder.addAll(measureNameTypes);

        final RelDataType rowType = typeBuilder.build();
        ns.setType(rowType);
    }

    /**
     * Checks that all pattern variables within a function are the same, and canonizes expressions
     * such as {@code PREV(B.price)} to {@code LAST(B.price, 0)}.
     */
    private SqlNode navigationInDefine(SqlNode node, String alpha) {
        Set<String> prefix = node.accept(new PatternValidator(false));
        Util.discard(prefix);
        node = new NavigationExpander().go(node);
        node = new NavigationReplacer(alpha).go(node);
        return node;
    }

    @Override
    public void validateAggregateParams(
            SqlCall aggCall,
            @Nullable SqlNode filter,
            @Nullable SqlNodeList distinctList,
            @Nullable SqlNodeList orderList,
            SqlValidatorScope scope) {
        // For "agg(expr)", expr cannot itself contain aggregate function
        // invocations.  For example, "SUM(2 * MAX(x))" is illegal; when
        // we see it, we'll report the error for the SUM (not the MAX).
        // For more than one level of nesting, the error which results
        // depends on the traversal order for validation.
        //
        // For a windowed aggregate "agg(expr)", expr can contain an aggregate
        // function. For example,
        //   SELECT AVG(2 * MAX(x)) OVER (PARTITION BY y)
        //   FROM t
        //   GROUP BY y
        // is legal. Only one level of nesting is allowed since non-windowed
        // aggregates cannot nest aggregates.

        // Store nesting level of each aggregate. If an aggregate is found at an invalid
        // nesting level, throw an assert.
        final AggFinder a;
        if (inWindow) {
            a = overFinder;
        } else {
            a = aggOrOverFinder;
        }

        for (SqlNode param : aggCall.getOperandList()) {
            final SqlCall nestedAgg = a.findAgg(param);
            if (nestedAgg != null) {
                if (scope instanceof OrderByScope) {
                    for (SqlNode node :
                            SqlUtil.getAncestry(param, n -> n == nestedAgg, n -> false)) {
                        final SqlNode original = getOriginal(node);
                        if (original instanceof SqlIdentifier
                                && ((SqlIdentifier) original).isSimple()) {
                            throw newValidationError(
                                    getOriginal(aggCall),
                                    RESOURCE.orderByAliasNestedAgg(
                                            ((SqlIdentifier) original).getSimple()));
                        }
                    }
                }
                throw newValidationError(aggCall, RESOURCE.nestedAggIllegal());
            }
            if (aggCall.getOperator().getSyntax() == SqlSyntax.ORDERED_FUNCTION
                    && param instanceof SqlNodeList) {
                for (SqlNode key : (SqlNodeList) param) {
                    SqlValidatorUtil.validateGeographyOrderKey(this, scope, key);
                }
            }
        }
        if (filter != null) {
            if (a.findAgg(filter) != null) {
                throw newValidationError(
                        scope instanceof OrderByScope ? getOriginal(filter) : filter,
                        RESOURCE.aggregateInFilterIllegal());
            }
        }
        if (distinctList != null) {
            for (SqlNode param : distinctList) {
                if (a.findAgg(param) != null) {
                    throw newValidationError(aggCall, RESOURCE.aggregateInWithinDistinctIllegal());
                }
                SqlValidatorUtil.validateGeographyHashKey(
                        this, param, deriveType(scope, param), "WITHIN DISTINCT");
            }
        }
        if (orderList != null) {
            for (SqlNode param : orderList) {
                if (a.findAgg(param) != null) {
                    throw newValidationError(aggCall, RESOURCE.aggregateInWithinGroupIllegal());
                }
                SqlValidatorUtil.validateGeographyOrderKey(this, scope, param);
            }
        }

        final SqlAggFunction op = (SqlAggFunction) aggCall.getOperator();
        final SqlLiteral quantifier = aggCall.getFunctionQuantifier();
        if ((quantifier != null
                        && quantifier.getValue() == SqlSelectKeyword.DISTINCT
                        && op.getDistinctOptionality() != Optionality.IGNORED)
                || op == SqlStdOperatorTable.APPROX_COUNT_DISTINCT
                || op.getKind() == SqlKind.MODE) {
            final SqlCall args =
                    op.getSyntax() == SqlSyntax.ORDERED_FUNCTION
                            ? ReturnTypes.stripOrderBy(ReturnTypes.stripSeparator(aggCall))
                            : aggCall;
            for (SqlNode param : args.getOperandList()) {
                if (!(param instanceof SqlIdentifier) || !((SqlIdentifier) param).isStar()) {
                    SqlValidatorUtil.validateGeographyHashKey(
                            this, param, deriveType(scope, param), op.getName());
                }
            }
        }
        switch (op.requiresGroupOrder()) {
            case MANDATORY:
                if (orderList == null || orderList.isEmpty()) {
                    throw newValidationError(
                            aggCall, RESOURCE.aggregateMissingWithinGroupClause(op.getName()));
                }
                break;
            case OPTIONAL:
                break;
            case IGNORED:
                // rewrite the order list to empty
                if (orderList != null) {
                    orderList.clear();
                }
                break;
            case FORBIDDEN:
                if (orderList != null && !orderList.isEmpty()) {
                    throw newValidationError(
                            aggCall, RESOURCE.withinGroupClauseIllegalInAggregate(op.getName()));
                }
                break;
            default:
                throw new AssertionError(op);
        }

        // Because there are two forms of the PERCENTILE_CONT/PERCENTILE_DISC functions,
        // they are distinguished by their operand count and then validated accordingly.
        // For example, the standard single operand form requires group order while the
        // 2-operand form allows for null treatment and requires an OVER() clause.
        if (op.isPercentile()) {
            switch (aggCall.operandCount()) {
                case 1:
                    assert op.requiresGroupOrder() == Optionality.MANDATORY;
                    assert orderList != null;
                    // Validate that percentile function have a single ORDER BY expression
                    if (orderList.size() != 1) {
                        throw newValidationError(
                                orderList, RESOURCE.orderByRequiresOneKey(op.getName()));
                    }
                    // Validate that the ORDER BY field is of NUMERIC type
                    SqlNode node = requireNonNull(orderList.get(0));
                    final RelDataType type = deriveType(scope, node);
                    final SqlTypeFamily family = type.getSqlTypeName().getFamily();
                    if (family == null || family.allowableDifferenceTypes().isEmpty()) {
                        throw newValidationError(
                                orderList,
                                RESOURCE.unsupportedTypeInOrderBy(
                                        type.getSqlTypeName().getName(), op.getName()));
                    }
                    break;
                case 2:
                    assert op.allowsNullTreatment();
                    assert op.requiresGroupOrder() == Optionality.FORBIDDEN;
                    break;
                default:
                    throw newValidationError(aggCall, RESOURCE.percentileFunctionsArgumentLimit());
            }
        }
    }

    @Override
    public void validateCall(SqlCall call, SqlValidatorScope scope) {
        final SqlOperator operator = call.getOperator();
        if ((call.operandCount() == 0)
                && (operator.getSyntax() == SqlSyntax.FUNCTION_ID)
                && !call.isExpanded()
                && !this.config.conformance().allowNiladicParentheses()) {
            // For example, "LOCALTIME()" is illegal. (It should be
            // "LOCALTIME", which would have been handled as a
            // SqlIdentifier.)
            throw handleUnresolvedFunction(call, operator, ImmutableList.of(), null);
        }

        SqlValidatorScope operandScope = scope.getOperandScope(call);

        if (operator instanceof SqlFunction
                && ((SqlFunction) operator).getFunctionType() == SqlFunctionCategory.MATCH_RECOGNIZE
                && !(operandScope instanceof MatchRecognizeScope)) {
            throw newValidationError(
                    call, Static.RESOURCE.functionMatchRecognizeOnly(call.toString()));
        }
        // Delegate validation to the operator.
        operator.validateCall(call, this, scope, operandScope);
    }

    /**
     * Validates that a particular feature is enabled. By default, all features are enabled;
     * subclasses may override this method to be more discriminating.
     *
     * @param feature feature being used, represented as a resource instance
     * @param context parser position context for error reporting, or null if
     */
    protected void validateFeature(Feature feature, SqlParserPos context) {
        // By default, do nothing except to verify that the resource
        // represents a real feature definition.
        assert feature.getProperties().get("FeatureDefinition") != null;
    }

    @Override
    public SqlLiteral resolveLiteral(SqlLiteral literal) {
        switch (literal.getTypeName()) {
            case UNKNOWN:
                final SqlUnknownLiteral unknownLiteral = (SqlUnknownLiteral) literal;
                final SqlIdentifier identifier =
                        new SqlIdentifier(unknownLiteral.tag, SqlParserPos.ZERO);
                final RelDataType type = catalogReader.getNamedType(identifier);
                final SqlTypeName typeName;
                if (type != null) {
                    typeName = type.getSqlTypeName();
                } else {
                    typeName = SqlTypeName.lookup(unknownLiteral.tag);
                }
                return unknownLiteral.resolve(typeName);

            default:
                return literal;
        }
    }

    public SqlNode expandSelectExpr(
            SqlNode expr, SelectScope scope, SqlSelect select, Map<String, SqlNode> expansions) {
        final Expander expander = new SelectExpander(this, scope, select, expansions);
        final SqlNode newExpr = expander.go(expr);
        if (expr != newExpr) {
            setOriginal(newExpr, expr);
        }
        return newExpr;
    }

    @Override
    public SqlNode expand(SqlNode expr, SqlValidatorScope scope) {
        final Expander expander = new Expander(this, scope);
        SqlNode newExpr = expander.go(expr);
        if (expr != newExpr) {
            setOriginal(newExpr, expr);
        }
        return newExpr;
    }

    /** Expands an expression in a GROUP BY, HAVING or QUALIFY clause. */
    private SqlNode extendedExpand(
            SqlNode expr, SqlValidatorScope scope, SqlSelect select, Clause clause) {
        final Expander expander = new ExtendedExpander(this, scope, select, expr, clause);
        SqlNode newExpr = expander.go(expr);
        if (expr != newExpr) {
            setOriginal(newExpr, expr);
        }
        return newExpr;
    }

    public SqlNode extendedExpandGroupBy(SqlNode expr, SqlValidatorScope scope, SqlSelect select) {
        return extendedExpand(expr, scope, select, Clause.GROUP_BY);
    }

    @Override
    public boolean isSystemField(RelDataTypeField field) {
        return false;
    }

    @Override
    public List<@Nullable List<String>> getFieldOrigins(SqlNode sqlQuery) {
        if (sqlQuery instanceof SqlExplain) {
            return emptyList();
        }
        final RelDataType rowType = getValidatedNodeType(sqlQuery);
        final int fieldCount = rowType.getFieldCount();
        if (!sqlQuery.isA(SqlKind.QUERY)) {
            return Collections.nCopies(fieldCount, null);
        }
        final List<@Nullable List<String>> list = new ArrayList<>();
        for (int i = 0; i < fieldCount; i++) {
            list.add(getFieldOrigin(sqlQuery, i));
        }
        return ImmutableNullableList.copyOf(list);
    }

    private @Nullable List<String> getFieldOrigin(SqlNode sqlQuery, int i) {
        if (sqlQuery instanceof SqlSelect) {
            SqlSelect sqlSelect = (SqlSelect) sqlQuery;
            final SelectScope scope = getRawSelectScopeNonNull(sqlSelect);
            final List<SqlNode> selectList =
                    requireNonNull(
                            scope.getExpandedSelectList(), () -> "expandedSelectList for " + scope);
            final SqlNode selectItem = stripAs(selectList.get(i));
            if (selectItem instanceof SqlIdentifier) {
                final SqlQualified qualified = scope.fullyQualify((SqlIdentifier) selectItem);
                SqlValidatorNamespace namespace =
                        requireNonNull(qualified.namespace, () -> "namespace for " + qualified);
                if (namespace.isWrapperFor(AliasNamespace.class)) {
                    AliasNamespace aliasNs =
                            requireNonNull(namespace.unwrap(AliasNamespace.class), "aliasNs");
                    SqlNode aliased =
                            requireNonNull(
                                    aliasNs.getNode(), () -> "sqlNode for aliasNs " + aliasNs);
                    namespace = getNamespaceOrThrow(stripAs(aliased));
                }

                final SqlValidatorTable table = namespace.getTable();
                if (table == null) {
                    return null;
                }
                final List<String> origin = new ArrayList<>(table.getQualifiedName());
                for (String name : qualified.suffix()) {
                    if (namespace.isWrapperFor(UnnestNamespace.class)) {
                        // If identifier is drawn from a repeated subrecord via unnest, add name of
                        // array field
                        UnnestNamespace unnestNamespace =
                                requireNonNull(
                                        namespace.unwrap(UnnestNamespace.class), "unnestNamespace");
                        final SqlQualified columnUnnestedFrom =
                                unnestNamespace.getColumnUnnestedFrom(name);
                        if (columnUnnestedFrom != null) {
                            origin.addAll(columnUnnestedFrom.suffix());
                        }
                    }
                    namespace = namespace.lookupChild(name);

                    if (namespace == null) {
                        return null;
                    }
                    origin.add(name);
                }
                return origin;
            }
            return null;
        } else if (sqlQuery instanceof SqlOrderBy) {
            return getFieldOrigin(((SqlOrderBy) sqlQuery).query, i);
        } else if (sqlQuery.isA(SqlKind.PIPE_QUERY)) {
            // A pipe query has the origins of its surrogate SELECT.
            final PipeNamespace ns = (PipeNamespace) getNamespaceOrThrow(sqlQuery);
            return getFieldOrigin(ns.getSurrogateSelect(), i);
        } else {
            return null;
        }
    }

    @Override
    public RelDataType getParameterRowType(SqlNode sqlQuery) {
        // NOTE: We assume that bind variables occur in depth-first tree
        // traversal in the same order that they occurred in the SQL text.
        final List<RelDataType> types = new ArrayList<>();
        // NOTE: but parameters on fetch/offset would be counted twice
        // as they are counted in the SqlOrderBy call and the inner SqlSelect call
        final Set<SqlNode> alreadyVisited = new HashSet<>();
        sqlQuery.accept(
                new SqlShuttle() {

                    @Override
                    public SqlNode visit(SqlDynamicParam param) {
                        if (alreadyVisited.add(param)) {
                            RelDataType type = getValidatedNodeType(param);
                            types.add(type);
                        }
                        return param;
                    }
                });
        return typeFactory.createStructType(
                types,
                new AbstractList<String>() {
                    @Override
                    public String get(int index) {
                        return "?" + index;
                    }

                    @Override
                    public int size() {
                        return types.size();
                    }
                });
    }

    private static boolean isPhysicalNavigation(SqlKind kind) {
        return kind == SqlKind.PREV || kind == SqlKind.NEXT;
    }

    private static boolean isLogicalNavigation(SqlKind kind) {
        return kind == SqlKind.FIRST || kind == SqlKind.LAST;
    }

    private static boolean isAggregation(SqlKind kind) {
        return kind == SqlKind.SUM
                || kind == SqlKind.SUM0
                || kind == SqlKind.AVG
                || kind == SqlKind.COUNT
                || kind == SqlKind.MAX
                || kind == SqlKind.MIN;
    }

    private static boolean isRunningOrFinal(SqlKind kind) {
        return kind == SqlKind.RUNNING || kind == SqlKind.FINAL;
    }

    private static boolean isSingleVarRequired(SqlKind kind) {
        return isPhysicalNavigation(kind) || isLogicalNavigation(kind) || isAggregation(kind);
    }

    // ~ Inner Classes ----------------------------------------------------------

    /** Common base class for DML statement namespaces. */
    public static class DmlNamespace extends IdentifierNamespace {
        protected DmlNamespace(
                SqlValidatorImpl validator,
                SqlNode id,
                SqlNode enclosingNode,
                SqlValidatorScope parentScope) {
            super(validator, id, enclosingNode, parentScope);
        }
    }

    /** Namespace for an INSERT statement. */
    private static class InsertNamespace extends DmlNamespace {
        private final SqlInsert node;

        InsertNamespace(
                SqlValidatorImpl validator,
                SqlInsert node,
                SqlNode enclosingNode,
                SqlValidatorScope parentScope) {
            super(validator, node.getTargetTable(), enclosingNode, parentScope);
            this.node = requireNonNull(node, "node");
        }

        @Override
        public @Nullable SqlNode getNode() {
            return node;
        }
    }

    /** Namespace for an UPDATE statement. */
    private static class UpdateNamespace extends DmlNamespace {
        private final SqlUpdate node;

        UpdateNamespace(
                SqlValidatorImpl validator,
                SqlUpdate node,
                SqlNode enclosingNode,
                SqlValidatorScope parentScope) {
            super(validator, node.getTargetTable(), enclosingNode, parentScope);
            this.node = requireNonNull(node, "node");
        }

        @Override
        public @Nullable SqlNode getNode() {
            return node;
        }
    }

    /** Namespace for a DELETE statement. */
    private static class DeleteNamespace extends DmlNamespace {
        private final SqlDelete node;

        DeleteNamespace(
                SqlValidatorImpl validator,
                SqlDelete node,
                SqlNode enclosingNode,
                SqlValidatorScope parentScope) {
            super(validator, node.getTargetTable(), enclosingNode, parentScope);
            this.node = requireNonNull(node, "node");
        }

        @Override
        public @Nullable SqlNode getNode() {
            return node;
        }
    }

    /** Namespace for a MERGE statement. */
    private static class MergeNamespace extends DmlNamespace {
        private final SqlMerge node;

        MergeNamespace(
                SqlValidatorImpl validator,
                SqlMerge node,
                SqlNode enclosingNode,
                SqlValidatorScope parentScope) {
            super(validator, node.getTargetTable(), enclosingNode, parentScope);
            this.node = requireNonNull(node, "node");
        }

        @Override
        public @Nullable SqlNode getNode() {
            return node;
        }
    }

    /** Visitor that retrieves pattern variables defined. */
    private static class PatternVarVisitor implements SqlVisitor<@Nullable Void> {
        private final MatchRecognizeScope scope;

        PatternVarVisitor(MatchRecognizeScope scope) {
            this.scope = scope;
        }

        @Override
        public @Nullable Void visit(SqlLiteral literal) {
            return null;
        }

        @Override
        public @Nullable Void visit(SqlCall call) {
            for (int i = 0; i < call.getOperandList().size(); i++) {
                call.getOperandList().get(i).accept(this);
            }
            return null;
        }

        @Override
        public @Nullable Void visit(SqlNodeList nodeList) {
            throw Util.needToImplement(nodeList);
        }

        @Override
        public @Nullable Void visit(SqlIdentifier id) {
            checkArgument(id.isSimple());
            scope.addPatternVar(id.getSimple());
            return null;
        }

        @Override
        public @Nullable Void visit(SqlDataTypeSpec type) {
            throw Util.needToImplement(type);
        }

        @Override
        public @Nullable Void visit(SqlDynamicParam param) {
            throw Util.needToImplement(param);
        }

        @Override
        public @Nullable Void visit(SqlIntervalQualifier intervalQualifier) {
            throw Util.needToImplement(intervalQualifier);
        }
    }

    /**
     * Visitor which derives the type of a given {@link SqlNode}.
     *
     * <p>Each method must return the derived type. This visitor is basically a single-use
     * dispatcher; the visit is never recursive.
     */
    private class DeriveTypeVisitor implements SqlVisitor<RelDataType> {
        private final SqlValidatorScope scope;

        DeriveTypeVisitor(SqlValidatorScope scope) {
            this.scope = scope;
        }

        @Override
        public RelDataType visit(SqlLiteral literal) {
            return resolveLiteral(literal).createSqlType(typeFactory);
        }

        @Override
        public RelDataType visit(SqlCall call) {
            // ----- FLINK MODIFICATION BEGIN -----
            FlinkSqlCallBinding flinkSqlCallBinding =
                    new FlinkSqlCallBinding(this.scope.getValidator(), scope, call);
            final SqlOperator operator = call.getOperator();
            return operator.deriveType(
                    SqlValidatorImpl.this, scope, flinkSqlCallBinding.permutedCall());
            // ----- FLINK MODIFICATION END -----
        }

        @Override
        public RelDataType visit(SqlNodeList nodeList) {
            // Operand is of a type that we can't derive a type for. If the
            // operand is of a peculiar type, such as a SqlNodeList, then you
            // should override the operator's validateCall() method so that it
            // doesn't try to validate that operand as an expression.
            throw Util.needToImplement(nodeList);
        }

        @Override
        public RelDataType visit(SqlIdentifier id) {
            // First check for builtin functions which don't have parentheses,
            // like "LOCALTIME".
            final SqlCall call = makeNullaryCall(id);
            if (call != null) {
                return call.getOperator().validateOperands(SqlValidatorImpl.this, scope, call);
            }

            RelDataType type = null;
            if (!(scope instanceof EmptyScope)) {
                id = scope.fullyQualify(id).identifier;
            }

            // Resolve the longest prefix of id that we can
            int i;
            for (i = id.names.size() - 1; i > 0; i--) {
                // REVIEW jvs 9-June-2005: The name resolution rules used
                // here are supposed to match SQL:2003 Part 2 Section 6.6
                // (identifier chain), but we don't currently have enough
                // information to get everything right.  In particular,
                // routine parameters are currently looked up via resolve;
                // we could do a better job if they were looked up via
                // resolveColumn.

                final SqlNameMatcher nameMatcher = catalogReader.nameMatcher();
                final SqlValidatorScope.ResolvedImpl resolved =
                        new SqlValidatorScope.ResolvedImpl();
                scope.resolve(id.names.subList(0, i), nameMatcher, false, resolved);
                if (resolved.count() == 1) {
                    // There's a namespace with the name we seek.
                    final SqlValidatorScope.Resolve resolve = resolved.only();
                    type = resolve.rowType();
                    for (SqlValidatorScope.Step p : Util.skip(resolve.path.steps())) {
                        type = type.getFieldList().get(p.i).getType();
                    }
                    break;
                }
            }

            // Give precedence to namespace found, unless there
            // are no more identifier components.
            if (type == null || id.names.size() == 1) {
                // See if there's a column with the name we seek in
                // precisely one of the namespaces in this scope.
                RelDataType colType = scope.resolveColumn(id.names.get(0), id);
                if (colType != null) {
                    type = colType;
                }
                ++i;
            }

            if (type == null) {
                final SqlIdentifier last = id.getComponent(i - 1, i);
                throw newValidationError(last, RESOURCE.unknownIdentifier(last.toString()));
            }

            // Resolve rest of identifier
            for (; i < id.names.size(); i++) {
                if (type.getSqlTypeName() == SqlTypeName.ANY
                        && SqlValidatorUtil.inLambdaWithUntypedParameters(scope)) {
                    // The lambda parameters' types are not known until the enclosing
                    // call has inferred its operand types.  Field resolution happens
                    // when the lambda type checker re-validates the lambda body.
                    return typeFactory.createTypeWithNullability(
                            typeFactory.createSqlType(SqlTypeName.ANY), true);
                }
                String name = id.names.get(i);
                final RelDataTypeField field;
                if (name.isEmpty()) {
                    // The wildcard "*" is represented as an empty name. It never
                    // resolves to a field.
                    name = "*";
                    field = null;
                } else {
                    final SqlNameMatcher nameMatcher = catalogReader.nameMatcher();
                    field = nameMatcher.field(type, name);
                }
                if (field == null) {
                    throw newValidationError(id.getComponent(i), RESOURCE.unknownField(name));
                }
                boolean recordIsNullable = type.isNullable();
                type = field.getType();
                if (recordIsNullable) {
                    // If parent record is nullable, field must also be nullable.
                    // Consider CREATE TABLE T(p ROW(k VARCHAR) NULL);
                    // Since T.p is nullable, T.p.k also has to be nullable, even if
                    // the type of k itself is not nullable.
                    type = getTypeFactory().enforceTypeWithNullability(type, true);
                }
            }
            type = SqlTypeUtil.addCharsetAndCollation(type, getTypeFactory());
            return type;
        }

        @Override
        public RelDataType visit(SqlDataTypeSpec dataType) {
            // Q. How can a data type have a type?
            // A. When it appears in an expression. (Say as the 2nd arg to the
            //    CAST operator.)
            validateDataType(dataType);
            return dataType.deriveType(SqlValidatorImpl.this);
        }

        @Override
        public RelDataType visit(SqlDynamicParam param) {
            return unknownType;
        }

        @Override
        public RelDataType visit(SqlIntervalQualifier intervalQualifier) {
            return typeFactory.createSqlIntervalType(intervalQualifier);
        }
    }

    /** Converts an expression into canonical form by fully-qualifying any identifiers. */
    private static class Expander extends SqlScopedShuttle {
        protected final SqlValidatorImpl validator;

        Expander(SqlValidatorImpl validator, SqlValidatorScope scope) {
            super(scope);
            this.validator = validator;
        }

        public SqlNode go(SqlNode root) {
            return requireNonNull(root.accept(this), () -> this + " returned null for " + root);
        }

        /** True if the exception ex indicates that name lookup has failed. */
        public static boolean isNotFoundException(Exception ex) {
            if (!(ex instanceof CalciteContextException)) {
                return false;
            }
            String message = ex.getMessage();
            if (message == null || !message.contains("not found")) {
                return false;
            }
            return true;
        }

        /** True if the exception ex indicates that a column is ambiguous. */
        public static boolean isAmbiguousException(Exception ex) {
            if (!(ex instanceof CalciteContextException)) {
                return false;
            }
            String message = ex.getMessage();
            if (message == null || !message.contains("is ambiguous")) {
                return false;
            }
            return true;
        }

        @Override
        public @Nullable SqlNode visit(SqlIdentifier id) {
            // First check for builtin functions which don't have
            // parentheses, like "LOCALTIME".
            final SqlCall call = validator.makeNullaryCall(id);
            if (call != null) {
                return call.accept(this);
            }
            final SqlIdentifier fqId = getScope().fullyQualify(id).identifier;
            SqlNode expandedExpr = expandDynamicStar(id, fqId);
            validator.setOriginal(expandedExpr, id);
            return expandedExpr;
        }

        @Override
        public @Nullable SqlNode visit(SqlLiteral literal) {
            return validator.resolveLiteral(literal);
        }

        @Override
        protected SqlNode visitScoped(SqlCall call) {
            switch (call.getKind()) {
                case SCALAR_QUERY:
                case CURRENT_VALUE:
                case NEXT_VALUE:
                case WITH:
                case LAMBDA:
                    return call;
                default:
                    break;
            }
            // SqlStarExclude is expanded by expandStarInRow at the ROW level;
            // its exclude identifiers must not be resolved as regular column references.
            if (call instanceof SqlStarExclude) {
                return call;
            }
            // Only visits arguments which are expressions. We don't want to
            // qualify non-expressions such as 'x' in 'empno * 5 AS x'.
            CallCopyingArgHandler argHandler = new CallCopyingArgHandler(call, false);
            call.getOperator().acceptCall(this, call, true, argHandler);
            final SqlNode result = expandStarInRow(argHandler.result());
            validator.setOriginal(result, call);
            return result;
        }

        /**
         * Expands star (*) within ROW constructors. For example, transforms {@code ROW(*)} or
         * {@code ROW(t.*)} into {@code ROW(col1, col2, ...)} based on available columns in scope.
         *
         * @param node Node to potentially expand
         * @return Original node if not a ROW with stars, otherwise expanded ROW
         */
        private SqlNode expandStarInRow(SqlNode node) {
            if (!(node instanceof SqlCall)) {
                return node;
            }
            final SqlCall call = (SqlCall) node;
            if (call.getKind() != SqlKind.ROW) {
                return node;
            }
            final SqlValidatorScope scope = getScope();
            if (!(scope instanceof SelectScope)) {
                // Check if any operand is a star identifier before throwing error
                for (SqlNode operand : call.getOperandList()) {
                    if (operand instanceof SqlStarExclude
                            || (operand instanceof SqlIdentifier
                                    && ((SqlIdentifier) operand).isStar())) {
                        throw validator.newValidationError(node, RESOURCE.rowStarNotAllowed());
                    }
                }
                return node;
            }
            final SelectScope selectScope = (SelectScope) scope;
            final List<SqlNode> expandedOperands = new ArrayList<>();
            final List<@Nullable String> expandedNames = new ArrayList<>();
            boolean expanded = false;

            // Retrieve field names stored in the operator (from ROW(v AS name, ...) syntax).
            final List<@Nullable String> origFieldNames =
                    call.getOperator() instanceof SqlRowOperator
                            ? ((SqlRowOperator) call.getOperator()).getFieldNames()
                            : null;

            int origIdx = 0;
            for (SqlNode operand : call.getOperandList()) {
                final SqlIdentifier starId;
                if (operand instanceof SqlStarExclude) {
                    starId = ((SqlStarExclude) operand).getStarIdentifier();
                } else if (operand instanceof SqlIdentifier && ((SqlIdentifier) operand).isStar()) {
                    starId = (SqlIdentifier) operand;
                } else {
                    starId = null;
                }
                if (starId != null) {
                    final int sizeBefore = expandedOperands.size();
                    final boolean expandedStar =
                            validator.expandStar(
                                    expandedOperands,
                                    validator.catalogReader.nameMatcher().createSet(),
                                    PairList.of(),
                                    false,
                                    selectScope,
                                    operand,
                                    true);
                    if (!expandedStar) {
                        throw new AssertionError("Row star expansion failed for " + starId);
                    }
                    // Each newly added operand is a SqlIdentifier; its last name component
                    // is the original column name.
                    for (int i = sizeBefore; i < expandedOperands.size(); i++) {
                        expandedNames.add(SqlValidatorUtil.alias(expandedOperands.get(i)));
                    }
                    expanded = true;
                } else {
                    expandedOperands.add(operand);
                    // Prefer the name from the original named-ROW operator; fall back to
                    // whatever alias can be derived from the operand expression itself.
                    final String name =
                            origFieldNames != null
                                            && origIdx < origFieldNames.size()
                                            && origFieldNames.get(origIdx) != null
                                    ? origFieldNames.get(origIdx)
                                    : SqlValidatorUtil.alias(operand);
                    expandedNames.add(name);
                }
                origIdx++;
            }
            if (!expanded) {
                return node;
            }
            // Assign unique names to all fields. The first occurrence of a name keeps
            // it as-is; subsequent duplicates get a compiler-generated suffix based on
            // the original column name (e.g. a second DEPTNO becomes DEPTNO0).
            final boolean caseSensitive = validator.catalogReader.nameMatcher().isCaseSensitive();
            final List<String> uniqueNames =
                    SqlValidatorUtil.uniquify(
                            expandedNames, SqlValidatorUtil.EXPR_SUGGESTER, caseSensitive);
            return new SqlRowOperator("ROW", uniqueNames)
                    .createCall(call.getParserPosition(), expandedOperands);
        }

        protected SqlNode expandDynamicStar(SqlIdentifier id, SqlIdentifier fqId) {
            if (DynamicRecordType.isDynamicStarColName(Util.last(fqId.names))
                    && !DynamicRecordType.isDynamicStarColName(Util.last(id.names))) {
                // Convert a column ref into ITEM(*, 'col_name')
                // for a dynamic star field in dynTable's rowType.
                return new SqlBasicCall(
                        SqlStdOperatorTable.ITEM,
                        ImmutableList.of(
                                fqId,
                                SqlLiteral.createCharString(
                                        Util.last(id.names), id.getParserPosition())),
                        id.getParserPosition());
            }
            return fqId;
        }
    }

    /**
     * Shuttle which walks over an expression in the ORDER BY clause, replacing usages of aliases
     * with the underlying expression.
     */
    class OrderExpressionExpander extends SqlScopedShuttle {
        private final List<String> aliasList;
        private final SqlSelect select;
        private final SqlNode root;

        OrderExpressionExpander(SqlSelect select, SqlNode root) {
            super(getOrderScope(select));
            this.select = select;
            this.root = root;
            this.aliasList = getNamespaceOrThrow(select).getRowType().getFieldNames();
        }

        public SqlNode go() {
            return requireNonNull(
                    root.accept(this), () -> "OrderExpressionExpander returned null for " + root);
        }

        @Override
        public @Nullable SqlNode visit(SqlLiteral literal) {
            // Ordinal markers, e.g. 'select a, b from t order by 2'.
            // Only recognize them if they are the whole expression,
            // and if the dialect permits.
            if (literal == root && config.conformance().isSortByOrdinal()) {
                switch (literal.getTypeName()) {
                    case DECIMAL:
                    case DOUBLE:
                        final int intValue = literal.intValue(false);
                        if (intValue >= 0) {
                            if (intValue < 1 || intValue > aliasList.size()) {
                                throw newValidationError(
                                        literal, RESOURCE.orderByOrdinalOutOfRange());
                            }

                            // SQL ordinals are 1-based, but Sort's are 0-based
                            int ordinal = intValue - 1;
                            return nthSelectItem(ordinal, literal.getParserPosition());
                        }
                        break;
                    default:
                        break;
                }
            }

            return super.visit(literal);
        }

        /** Returns the <code>ordinal</code>th item in the select list. */
        private SqlNode nthSelectItem(int ordinal, final SqlParserPos pos) {
            // TODO: Don't expand the list every time. Maybe keep an expanded
            // version of each expression -- select lists and identifiers -- in
            // the validator.

            SqlNodeList expandedSelectList =
                    expandStar(SqlNonNullableAccessors.getSelectList(select), select, false);
            SqlNode expr = expandedSelectList.get(ordinal);
            expr = stripAs(expr);
            if (expr instanceof SqlIdentifier) {
                expr = getScope().fullyQualify((SqlIdentifier) expr).identifier;
            }

            // Create a copy of the expression with the position of the order
            // item.
            return expr.clone(pos);
        }

        @Override
        public SqlNode visit(SqlIdentifier id) {
            // A lambda parameter can have the same name as a select item
            for (SqlValidatorScope s = getScope();
                    s instanceof SqlLambdaScope;
                    s = ((SqlLambdaScope) s).getParent()) {
                if (((SqlLambdaScope) s).isParameter(id)) {
                    return id;
                }
            }

            // Aliases, e.g. 'select a as x, b from t order by x'.
            if (id.isSimple() && config.conformance().isSortByAlias()) {
                String alias = id.getSimple();
                final SqlValidatorNamespace selectNs = getNamespaceOrThrow(select);
                final RelDataType rowType = selectNs.getRowTypeSansSystemColumns();
                final SqlNameMatcher nameMatcher = catalogReader.nameMatcher();
                RelDataTypeField field = nameMatcher.field(rowType, alias);
                if (field != null) {
                    final SqlNode expanded =
                            nthSelectItem(field.getIndex(), id.getParserPosition());
                    if (getScope() instanceof SqlLambdaScope) {
                        // The select item replaces the alias in the lambda body
                        checkLegalInLambda(expanded, id);
                    }
                    setOriginal(expanded, id);
                    return expanded;
                }
            }

            // Expand unqualified common columns of NATURAL or USING joins,
            // e.g. 'select name from emp join dept using (deptno) order by deptno'.
            // Otherwise, name resolution would fail with an ambiguity error.
            if (id.isSimple()) {
                final SelectScope selectScope = getRawSelectScopeNonNull(select);
                final SqlNode common = expandCommonColumn(select, id, selectScope, false);
                if (common != id) {
                    return common;
                }
            }

            // Otherwise, look up the name as a column
            try {
                return getScope().fullyQualify(id).identifier;
            } catch (CalciteContextException e) {
                // The lookup failed, but the name may be a function without
                // parentheses, such as CURRENT_DATE. Expander handles these, but it
                // skips lambda bodies.
                if (getScope() instanceof SqlLambdaScope && makeNullaryCall(id) != null) {
                    // Keep the name. Type derivation and SqlToRelConverter turn it into
                    // a call later, as they do for lambdas in SELECT.
                    return id;
                }
                throw e;
            }
        }

        /**
         * Returns whether a lambda scope belongs to the ORDER BY clause. A lambda that an alias
         * brought in belongs to the SELECT clause.
         */
        private boolean isInOrderBy(SqlValidatorScope scope) {
            while (scope instanceof SqlLambdaScope) {
                scope = ((SqlLambdaScope) scope).getParent();
            }
            return scope == getOrderScope(select);
        }

        @Override
        protected @Nullable SqlNode visitScoped(SqlCall call) {
            // Don't attempt to expand sub-queries. We haven't implemented
            // these yet.
            if (call instanceof SqlSelect) {
                return call;
            }
            // The validator maps the lambda node to its scope, so keep the node,
            // replace its body, and validate the lambda again. Do not change a
            // lambda of the SELECT clause: the SELECT clause uses the same node.
            if (call instanceof SqlLambda) {
                final SqlLambda lambda = (SqlLambda) call;
                if (!isInOrderBy(getScope())) {
                    return lambda;
                }
                final SqlNode body = lambda.getExpression();
                final SqlNode expandedBody = requireNonNull(body.accept(this), "expandedBody");
                if (expandedBody != body) {
                    lambda.setOperand(1, expandedBody);
                    validateLambda(lambda);
                }
                return lambda;
            }
            // Only visit expression arguments. For DOT calls (e.g. 'employees[1].detail'),
            // operand[1] is a field name, not a column reference, and must not be qualified.
            CallCopyingArgHandler argHandler = new CallCopyingArgHandler(call, false);
            call.getOperator().acceptCall(this, call, true, argHandler);
            final SqlNode expanded = argHandler.result();
            setOriginal(expanded, call);
            return expanded;
        }
    }

    /**
     * Converts an expression into canonical form by fully-qualifying any identifiers. For common
     * columns in USING, it will be converted to COALESCE(A.col, B.col) AS col. When using a
     * conformance that allows isSelectAlias, it expands identifiers that refer to local select
     * expressions into the expressions themselves.
     */
    static class SelectExpander extends Expander {
        final SqlSelect select;
        // Maps simple identifiers to their expansions.
        final Map<String, SqlNode> expansions;
        // List of identifiers that are currently being looked-up.  Used to detect
        // circular dependencies when SqlConformance#isSelectAlias is ANY.
        final Set<String> lookingUp;
        @Nullable SqlNode root = null;

        private SelectExpander(
                SqlValidatorImpl validator,
                SelectScope scope,
                SqlSelect select,
                Map<String, SqlNode> expansions,
                Set<String> lookingUp) {
            super(validator, scope);
            this.select = select;
            this.expansions = expansions;
            this.lookingUp = lookingUp;
        }

        /**
         * Creates an expander for the items in a SELECT list.
         *
         * @param validator Validator to use.
         * @param scope Scope to lookup identifiers in.
         * @param select Select that is being expanded.
         * @param expansions List of expansions computed for identifiers that are defined in the
         *     current select list and also used in the select list. Only used if {@link
         *     SqlConformance#isSelectAlias()} requires it.
         */
        private SelectExpander(
                SqlValidatorImpl validator,
                SelectScope scope,
                SqlSelect select,
                Map<String, SqlNode> expansions) {
            this(validator, scope, select, expansions, new HashSet<>());
        }

        private SelectExpander(SelectExpander expander) {
            this(
                    expander.validator,
                    (SelectScope) expander.getScope(),
                    expander.select,
                    expander.expansions,
                    expander.lookingUp);
        }

        @Override
        public SqlNode go(SqlNode root) {
            this.root = root;
            return super.go(root);
        }

        @Override
        public @Nullable SqlNode visit(SqlIdentifier id) {
            final SqlNode node = validator.expandCommonColumn(select, id, (SelectScope) getScope());
            if (node != id) {
                return node;
            } else {
                try {
                    return super.visit(id);
                } catch (Exception ex) {
                    if (!isNotFoundException(ex)) {
                        throw ex;
                    }
                    // This point is reached only if the name lookup failed using standard rules
                    SqlConformance.SelectAliasLookup selectAlias =
                            validator.getConformance().isSelectAlias();
                    if (selectAlias == SqlConformance.SelectAliasLookup.UNSUPPORTED
                            || !id.isSimple()) {
                        throw ex;
                    }
                    return expandAliases(id, (CalciteContextException) ex);
                    // end of catch block
                }
            }
        }

        // Handle "SELECT expr as X, X+1 as Y"
        // where X is not defined previously.
        // Try to look up the item in the select list itself.
        private SqlNode expandAliases(SqlIdentifier id, CalciteContextException ex) {
            String name = id.getSimple();
            if (lookingUp.contains(name)) {
                final String dependentColumns =
                        lookingUp.stream().map(s -> "'" + s + "'").collect(joining(", "));
                throw validator.newValidationError(
                        id, RESOURCE.columnIsCyclic(name, dependentColumns));
            }
            SqlConformance.SelectAliasLookup selectAlias =
                    validator.getConformance().isSelectAlias();
            // Check whether we already have an expansion for this identifier
            SqlNode expr = null;
            if (expansions.containsKey(name)) {
                expr = expansions.get(name);
            } else {
                final SqlNameMatcher nameMatcher = validator.catalogReader.nameMatcher();
                int matches = 0;
                for (SqlNode s : select.getSelectList()) {
                    if (s == this.root
                            && selectAlias == SqlConformance.SelectAliasLookup.LEFT_TO_RIGHT) {
                        // Stop lookup at the current item
                        break;
                    }
                    final String alias = SqlValidatorUtil.alias(s);
                    if (alias != null && nameMatcher.matches(alias, name)) {
                        expr = s;
                        matches++;
                    }
                }
                if (matches == 0) {
                    // Throw the original exception
                    throw ex;
                } else if (matches > 1) {
                    // More than one column has this alias.
                    throw validator.newValidationError(id, RESOURCE.columnAmbiguous(name));
                }
                expr = stripAs(requireNonNull(expr, "expr"));
            }
            // Recursively expand the result
            lookingUp.add(name);
            SelectExpander expander = new SelectExpander(this);
            final SqlNode newExpr = expander.go(expr);
            lookingUp.remove(name);
            if (expr != newExpr) {
                validator.setOriginal(newExpr, expr);
            }
            expr = newExpr;
            if (expr instanceof SqlIdentifier) {
                expr = getScope().fullyQualify((SqlIdentifier) expr).identifier;
            }
            if (expansions.putIfAbsent(name, expr) == null) {
                validator.setOriginal(expr, id);
            }
            return expr;
        }
    }

    /**
     * Shuttle which walks over an expression in the GROUP BY/HAVING clause, replacing usages of
     * aliases or ordinals with the underlying expression.
     */
    static class ExtendedExpander extends Expander {
        final SqlSelect select;
        final SqlNode root;
        final Clause clause;
        // This contains the ordinal nodes in a GROUP BY that may need to be expanded
        // into column names when using a conformance that allows ordinals in group bys
        // E.g., For GROUP BY 1, 1 will be in this list
        // For GROUP BY CUBE(1), 1 will also be in this list
        final Set<SqlNode> aliasOrdinalExpandSet = Sets.newIdentityHashSet();

        ExtendedExpander(
                SqlValidatorImpl validator,
                SqlValidatorScope scope,
                SqlSelect select,
                SqlNode root,
                Clause clause) {
            super(validator, scope);
            this.select = select;
            this.root = root;
            this.clause = clause;
            if (clause == Clause.GROUP_BY) {
                addExpandableOrdinals();
            }
        }

        @Override
        public @Nullable SqlNode visit(SqlIdentifier id) {
            if (!id.isSimple()) {
                return super.visit(id);
            }

            final SelectScope selectScope = validator.getRawSelectScopeNonNull(select);
            final boolean replaceAliases = clause.shouldReplaceAliases(validator.config);
            try {
                // First try a standard expansion
                if (clause == Clause.GROUP_BY) {
                    SqlNode node = validator.expandCommonColumn(select, id, selectScope);
                    if (node != id) {
                        return node;
                    }
                    return super.visit(id);
                }
            } catch (Exception ex) {
                // This behavior is from MySQL:
                // - if there is no column in the FROM with the name used in the GROUP BY
                //   then look for a column alias in the SELECT
                // - if there are multiple columns in the FROM with the name used in the GROUP BY,
                //   then also look for a column alias in the SELECT
                if (!Expander.isNotFoundException(ex) && !Expander.isAmbiguousException(ex)) {
                    throw ex;
                }
                if (!replaceAliases) {
                    throw ex;
                }
                // Continue execution, trying to replace alias
            }

            final SqlNameMatcher nameMatcher = validator.catalogReader.nameMatcher();

            if (clause == Clause.HAVING) {
                if (!replaceAliases) {
                    return id;
                }

                // Do not expand aliases in HAVING if they are being grouped on
                SqlNodeList list = select.getGroup();
                if (list != null) {
                    // HAVING can be used without GROUP BY
                    for (SqlNode node : list) {
                        if (node instanceof SqlIdentifier) {
                            SqlIdentifier grouped = (SqlIdentifier) node;
                            if (nameMatcher.matches(id.getSimple(), Util.last(grouped.names))) {
                                return id;
                            }
                        }
                    }
                }
            }
            String name = id.getSimple();
            SqlNode expr = null;
            int n = 0;
            for (SqlNode s : SqlNonNullableAccessors.getSelectList(select)) {
                final String alias = SqlValidatorUtil.alias(s);
                if (alias != null && nameMatcher.matches(alias, name)) {
                    expr = s;
                    n++;
                }
            }

            if (n == 0) {
                return super.visit(id);
            } else if (n > 1) {
                // More than one column has this alias.
                throw validator.newValidationError(id, RESOURCE.columnAmbiguous(name));
            }
            Iterable<SqlCall> allAggList = validator.aggFinder.findAll(ImmutableList.of(root));
            for (SqlCall agg : allAggList) {
                if (clause == Clause.HAVING && containsIdentifier(agg, id)) {
                    return super.visit(id);
                }
            }

            // expr cannot be null; in that case n = 0 would have returned
            requireNonNull(expr, "expr");
            if ((clause == Clause.SELECT
                            && (validator.getConformance().isSelectAlias()
                                    != SqlConformance.SelectAliasLookup.UNSUPPORTED))
                    || clause == Clause.GROUP_BY) {
                Map<String, SqlNode> expansions = new HashMap<>();
                final Expander expander =
                        new SelectExpander(validator, selectScope, select, expansions);
                expr = expander.go(expr);
            }
            expr = stripAs(expr);
            if (expr instanceof SqlIdentifier) {
                SqlIdentifier sid = (SqlIdentifier) expr;
                final SqlIdentifier fqId = getScope().fullyQualify(sid).identifier;
                expr = expandDynamicStar(sid, fqId);
            }

            return expr;
        }

        @Override
        public @Nullable SqlNode visit(SqlLiteral literal) {
            if (clause != Clause.GROUP_BY || !validator.config().conformance().isGroupByOrdinal()) {
                return super.visit(literal);
            }
            boolean isOrdinalLiteral = aliasOrdinalExpandSet.contains(literal);
            if (isOrdinalLiteral) {
                switch (literal.getTypeName()) {
                    case DECIMAL:
                    case DOUBLE:
                        final int intValue = literal.intValue(false);
                        if (intValue >= 0) {
                            if (intValue < 1
                                    || intValue
                                            > SqlNonNullableAccessors.getSelectList(select)
                                                    .size()) {
                                throw validator.newValidationError(
                                        literal, RESOURCE.orderByOrdinalOutOfRange());
                            }

                            // SQL ordinals are 1-based, but Sort's are 0-based
                            int ordinal = intValue - 1;
                            return stripAs(
                                    SqlNonNullableAccessors.getSelectList(select).get(ordinal));
                        }
                        break;
                    default:
                        break;
                }
            }
            return super.visit(literal);
        }

        /** Add all possible expandable 'group by' ordinals to {@link aliasOrdinalExpandSet}. */
        @RequiresNonNull({"root"})
        private void addExpandableOrdinals() {
            switch (root.getKind()) {
                case LITERAL:
                    aliasOrdinalExpandSet.add(root);
                    break;
                case GROUPING_SETS:
                case ROLLUP:
                case CUBE:
                    if (root instanceof SqlBasicCall) {
                        List<SqlNode> operandList = ((SqlBasicCall) root).getOperandList();
                        for (SqlNode sqlNode : operandList) {
                            addOrdinal2ExpandSet(sqlNode);
                        }
                    }
                    break;
                default:
                    break;
            }
        }

        /**
         * Literal in grouping sets, rollup, cube will be expanded.
         *
         * @param sqlNode expression within grouping sets, rollup, cube
         */
        private void addOrdinal2ExpandSet(SqlNode sqlNode) {
            if (sqlNode.getKind() == SqlKind.ROW) {
                List<SqlNode> rowOperandList = ((SqlCall) sqlNode).getOperandList();
                for (SqlNode node : rowOperandList) {
                    addOrdinal2ExpandSet(node);
                }
            } else if (sqlNode.getKind() == SqlKind.LITERAL) {
                aliasOrdinalExpandSet.add(sqlNode);
            }
        }

        /**
         * Returns whether a given node contains a {@link SqlIdentifier}.
         *
         * @param sqlNode a SqlNode
         * @param target a SqlIdentifier
         */
        private boolean containsIdentifier(SqlNode sqlNode, SqlIdentifier target) {
            try {
                SqlVisitor<@Nullable Void> visitor =
                        new SqlBasicVisitor<@Nullable Void>() {
                            @Override
                            public @Nullable Void visit(SqlIdentifier identifier) {
                                if (identifier.equalsDeep(target, Litmus.IGNORE)) {
                                    throw new Util.FoundOne(target);
                                }
                                return super.visit(identifier);
                            }
                        };
                sqlNode.accept(visitor);
                return false;
            } catch (Util.FoundOne e) {
                Util.swallow(e, null);
                return true;
            }
        }
    }

    /** Information about an identifier in a particular scope. */
    protected static class IdInfo {
        public final SqlValidatorScope scope;
        public final SqlIdentifier id;

        public IdInfo(SqlValidatorScope scope, SqlIdentifier id) {
            this.scope = scope;
            this.id = id;
        }
    }

    /** Utility object used to maintain information about the parameters in a function call. */
    protected static class FunctionParamInfo {
        /**
         * Maps a cursor (based on its position relative to other cursor parameters within a
         * function call) to the query associated with the cursor.
         */
        public final Map<Integer, SqlNode> cursorPosToQueryMap;

        /**
         * Maps a column list parameter to the parent cursor parameter it references. The parameters
         * are id'd by their names.
         */
        public final Map<String, String> columnListParamToParentCursorMap;

        public FunctionParamInfo() {
            cursorPosToQueryMap = new HashMap<>();
            columnListParamToParentCursorMap = new HashMap<>();
        }
    }

    /** Modify the nodes in navigation function such as FIRST, LAST, PREV AND NEXT. */
    private static class NavigationModifier extends SqlShuttle {
        public SqlNode go(SqlNode node) {
            return requireNonNull(
                    node.accept(this), () -> "NavigationModifier returned for " + node);
        }
    }

    /**
     * Shuttle that expands navigation expressions in a MATCH_RECOGNIZE clause.
     *
     * <p>Examples:
     *
     * <ul>
     *   <li>{@code PREV(A.price + A.amount)} &rarr; {@code PREV(A.price) + PREV(A.amount)}
     *   <li>{@code FIRST(A.price * 2)} &rarr; {@code FIRST(A.PRICE) * 2}
     * </ul>
     */
    private static class NavigationExpander extends NavigationModifier {
        final @Nullable SqlOperator op;
        final @Nullable SqlNode offset;

        NavigationExpander() {
            this(null, null);
        }

        NavigationExpander(@Nullable SqlOperator operator, @Nullable SqlNode offset) {
            this.offset = offset;
            this.op = operator;
        }

        @Override
        public @Nullable SqlNode visit(SqlCall call) {
            SqlKind kind = call.getKind();
            List<SqlNode> operands = call.getOperandList();
            List<@Nullable SqlNode> newOperands = new ArrayList<>();

            if (call.getFunctionQuantifier() != null
                    && call.getFunctionQuantifier().getValue() == SqlSelectKeyword.DISTINCT) {
                final SqlParserPos pos = call.getParserPosition();
                throw SqlUtil.newContextException(
                        pos, Static.RESOURCE.functionQuantifierNotAllowed(call.toString()));
            }

            if (isLogicalNavigation(kind) || isPhysicalNavigation(kind)) {
                SqlNode inner = operands.get(0);
                SqlNode offset = operands.get(1);

                // merge two straight prev/next, update offset
                if (isPhysicalNavigation(kind)) {
                    SqlKind innerKind = inner.getKind();
                    if (isPhysicalNavigation(innerKind)) {
                        List<SqlNode> innerOperands = ((SqlCall) inner).getOperandList();
                        SqlNode innerOffset = innerOperands.get(1);
                        SqlOperator newOperator =
                                innerKind == kind
                                        ? SqlStdOperatorTable.PLUS
                                        : SqlStdOperatorTable.MINUS;
                        offset = newOperator.createCall(SqlParserPos.ZERO, offset, innerOffset);
                        inner =
                                call.getOperator()
                                        .createCall(
                                                SqlParserPos.ZERO, innerOperands.get(0), offset);
                    }
                }
                SqlNode newInnerNode =
                        inner.accept(new NavigationExpander(call.getOperator(), offset));
                if (op != null) {
                    newInnerNode = op.createCall(SqlParserPos.ZERO, newInnerNode, this.offset);
                }
                return newInnerNode;
            }

            if (!operands.isEmpty()) {
                for (SqlNode node : operands) {
                    if (node != null) {
                        SqlNode newNode = node.accept(new NavigationExpander());
                        if (op != null) {
                            newNode = op.createCall(SqlParserPos.ZERO, newNode, offset);
                        }
                        newOperands.add(newNode);
                    } else {
                        newOperands.add(null);
                    }
                }
                return call.getOperator().createCall(SqlParserPos.ZERO, newOperands);
            } else {
                if (op == null) {
                    return call;
                } else {
                    return op.createCall(SqlParserPos.ZERO, call, offset);
                }
            }
        }

        @Override
        public SqlNode visit(SqlIdentifier id) {
            if (op == null) {
                return id;
            } else {
                return op.createCall(SqlParserPos.ZERO, id, offset);
            }
        }
    }

    /**
     * Shuttle that replaces {@code A as A.price > PREV(B.price)} with {@code PREV(A.price, 0) >
     * LAST(B.price, 0)}.
     *
     * <p>Replacing {@code A.price} with {@code PREV(A.price, 0)} makes the implementation of {@link
     * RexVisitor#visitPatternFieldRef(RexPatternFieldRef)} more unified. Otherwise, it's difficult
     * to implement this method. If it returns the specified field, then the navigation such as
     * {@code PREV(A.price, 1)} becomes impossible; if not, then comparisons such as {@code A.price
     * > PREV(A.price, 1)} become meaningless.
     */
    private static class NavigationReplacer extends NavigationModifier {
        private final String alpha;

        NavigationReplacer(String alpha) {
            this.alpha = alpha;
        }

        @Override
        public @Nullable SqlNode visit(SqlCall call) {
            SqlKind kind = call.getKind();
            if (isLogicalNavigation(kind) || isAggregation(kind) || isRunningOrFinal(kind)) {
                return call;
            }

            switch (kind) {
                case PREV:
                    final List<SqlNode> operands = call.getOperandList();
                    if (operands.get(0) instanceof SqlIdentifier) {
                        String name = ((SqlIdentifier) operands.get(0)).names.get(0);
                        return name.equals(alpha)
                                ? call
                                : SqlStdOperatorTable.LAST.createCall(SqlParserPos.ZERO, operands);
                    }
                    break;
                default:
                    break;
            }
            return super.visit(call);
        }

        @Override
        public SqlNode visit(SqlIdentifier id) {
            if (id.isSimple()) {
                return id;
            }
            SqlOperator operator =
                    id.names.get(0).equals(alpha)
                            ? SqlStdOperatorTable.PREV
                            : SqlStdOperatorTable.LAST;

            return operator.createCall(
                    SqlParserPos.ZERO, id, SqlLiteral.createExactNumeric("0", SqlParserPos.ZERO));
        }
    }

    /** Validates that within one navigation function, the pattern var is the same. */
    private class PatternValidator extends SqlBasicVisitor<@Nullable Set<String>> {
        private final boolean isMeasure;
        int firstLastCount;
        int prevNextCount;
        int aggregateCount;
        int argIndex;
        int argCount;

        PatternValidator(boolean isMeasure) {
            this(isMeasure, 0, 0, 0, 0, 0);
        }

        PatternValidator(
                boolean isMeasure,
                int firstLastCount,
                int prevNextCount,
                int aggregateCount,
                int index,
                int argCount) {
            this.isMeasure = isMeasure;
            this.firstLastCount = firstLastCount;
            this.prevNextCount = prevNextCount;
            this.aggregateCount = aggregateCount;
            this.argIndex = index;
            this.argCount = argCount;
        }

        // ----- FLINK MODIFICATION END -----

        @Override
        public Set<String> visit(SqlCall call) {
            boolean isSingle = false;
            Set<String> vars = new HashSet<>();
            SqlKind kind = call.getKind();
            List<SqlNode> operands = call.getOperandList();

            if (isSingleVarRequired(kind)) {
                isSingle = true;
                if (isPhysicalNavigation(kind)) {
                    if (isMeasure) {
                        throw newValidationError(
                                call,
                                Static.RESOURCE.patternPrevFunctionInMeasure(call.toString()));
                    }
                    if (firstLastCount != 0) {
                        throw newValidationError(
                                call, Static.RESOURCE.patternPrevFunctionOrder(call.toString()));
                    }
                    prevNextCount++;
                } else if (isLogicalNavigation(kind)) {
                    if (firstLastCount != 0) {
                        throw newValidationError(
                                call, Static.RESOURCE.patternPrevFunctionOrder(call.toString()));
                    }
                    firstLastCount++;
                } else if (isAggregation(kind)) {
                    // cannot apply aggregation in PREV/NEXT, FIRST/LAST
                    if (firstLastCount != 0 || prevNextCount != 0) {
                        throw newValidationError(
                                call,
                                Static.RESOURCE.patternAggregationInNavigation(call.toString()));
                    }
                    if (kind == SqlKind.COUNT && call.getOperandList().size() > 1) {
                        throw newValidationError(call, Static.RESOURCE.patternCountFunctionArg());
                    }
                    aggregateCount++;
                }
            }

            if (isRunningOrFinal(kind) && !isMeasure) {
                throw newValidationError(
                        call, Static.RESOURCE.patternRunningFunctionInDefine(call.toString()));
            }

            for (int i = 0; i < operands.size(); i++) {
                SqlNode node = operands.get(i);
                if (node != null) {
                    vars.addAll(
                            requireNonNull(
                                    node.accept(
                                            new PatternValidator(
                                                    isMeasure,
                                                    firstLastCount,
                                                    prevNextCount,
                                                    aggregateCount,
                                                    i,
                                                    operands.size())),
                                    () -> "node.accept(PatternValidator) for node " + node));
                }
            }
            // ----- FLINK MODIFICATION END -----

            if (isSingle) {
                switch (kind) {
                    case COUNT:
                        if (vars.size() > 1) {
                            throw newValidationError(
                                    call, Static.RESOURCE.patternCountFunctionArg());
                        }
                        break;
                    default:
                        if (operands.isEmpty()
                                || !(operands.get(0) instanceof SqlCall)
                                || ((SqlCall) operands.get(0)).getOperator()
                                        != SqlStdOperatorTable.CLASSIFIER) {
                            if (vars.isEmpty()) {
                                throw newValidationError(
                                        call,
                                        Static.RESOURCE.patternFunctionNullCheck(call.toString()));
                            }
                            if (vars.size() != 1) {
                                throw newValidationError(
                                        call,
                                        Static.RESOURCE.patternFunctionVariableCheck(
                                                call.toString()));
                            }
                        }
                        break;
                }
            }
            return vars;
        }

        @Override
        public Set<String> visit(SqlIdentifier identifier) {
            boolean check = prevNextCount > 0 || firstLastCount > 0 || aggregateCount > 0;
            Set<String> vars = new HashSet<>();
            if (identifier.names.size() > 1 && check) {
                vars.add(identifier.names.get(0));
            }
            return vars;
        }

        @Override
        public Set<String> visit(SqlLiteral literal) {
            if ((this.argCount == 1 || this.argIndex < this.argCount - 1)
                    && (this.firstLastCount > 0 || this.prevNextCount > 0)
                    && !SqlUtil.isNull(literal)) {
                return ImmutableSet.of(requireNonNull(literal.toValue()));
            } else {
                return ImmutableSet.of();
            }
        }

        @Override
        public Set<String> visit(SqlIntervalQualifier qualifier) {
            return ImmutableSet.of();
        }

        @Override
        public Set<String> visit(SqlDataTypeSpec type) {
            return ImmutableSet.of();
        }

        @Override
        public Set<String> visit(SqlDynamicParam param) {
            return ImmutableSet.of();
        }
    }

    /** Permutation of fields in NATURAL JOIN or USING. */
    private class Permute {
        final List<ImmutableIntList> sources;
        final RelDataType rowType;
        final boolean trivial;
        final int offset;

        Permute(SqlNode from, int offset) {
            this.offset = offset;
            switch (from.getKind()) {
                case JOIN:
                    final SqlJoin join = (SqlJoin) from;
                    final Permute left = new Permute(join.getLeft(), offset);
                    final int fieldCount =
                            getValidatedNodeType(join.getLeft()).getFieldList().size();
                    final Permute right = new Permute(join.getRight(), offset + fieldCount);
                    final List<String> names = usingNames(join);
                    final List<ImmutableIntList> sources = new ArrayList<>();
                    final Set<ImmutableIntList> sourceSet = new HashSet<>();
                    final RelDataTypeFactory.Builder b = typeFactory.builder();
                    if (names != null) {
                        for (String name : names) {
                            final RelDataTypeField f = left.field(name);
                            final ImmutableIntList source = left.sources.get(f.getIndex());
                            sourceSet.add(source);
                            final RelDataTypeField f2 = right.field(name);
                            final ImmutableIntList source2 = right.sources.get(f2.getIndex());
                            sourceSet.add(source2);
                            sources.add(source.appendAll(source2));
                            final boolean nullable =
                                    (f.getType().isNullable()
                                                    || join.getJoinType().generatesNullsOnLeft())
                                            && (f2.getType().isNullable()
                                                    || join.getJoinType().generatesNullsOnRight());
                            b.add(f).nullable(nullable);
                        }
                    }
                    for (RelDataTypeField f : left.rowType.getFieldList()) {
                        final ImmutableIntList source = left.sources.get(f.getIndex());
                        if (sourceSet.add(source)) {
                            sources.add(source);
                            b.add(f);
                        }
                    }
                    for (RelDataTypeField f : right.rowType.getFieldList()) {
                        final ImmutableIntList source = right.sources.get(f.getIndex());
                        if (sourceSet.add(source)) {
                            sources.add(source);
                            b.add(f);
                        }
                    }
                    rowType = b.build();
                    this.sources = ImmutableList.copyOf(sources);
                    this.trivial =
                            left.trivial && right.trivial && (names == null || names.isEmpty());
                    break;

                default:
                    rowType = getValidatedNodeType(from);
                    this.sources =
                            Functions.generate(
                                    rowType.getFieldCount(), i -> ImmutableIntList.of(offset + i));
                    this.trivial = true;
            }
        }

        private RelDataTypeField field(String name) {
            RelDataTypeField field = catalogReader.nameMatcher().field(rowType, name);
            if (field == null) {
                throw new AssertionError("field " + name + " was not found in " + rowType);
            }
            return field;
        }

        /** Moves fields according to the permutation. */
        void permute(List<SqlNode> selectItems, PairList<String, RelDataType> fields) {
            if (trivial) {
                return;
            }

            final List<SqlNode> oldSelectItems = ImmutableList.copyOf(selectItems);
            selectItems.clear();
            selectItems.addAll(oldSelectItems.subList(0, offset));
            final PairList<String, RelDataType> oldFields = fields.immutable();
            fields.clear();
            fields.addAll(oldFields.subList(0, offset));
            for (ImmutableIntList source : sources) {
                final int p0 = source.get(0);
                Map.Entry<String, RelDataType> field = oldFields.get(p0);
                final String name = field.getKey();
                RelDataType type = field.getValue();
                SqlNode selectItem = oldSelectItems.get(p0);
                for (int p1 : Util.skip(source)) {
                    final Map.Entry<String, RelDataType> field1 = oldFields.get(p1);
                    final SqlNode selectItem1 = oldSelectItems.get(p1);
                    final RelDataType type1 = field1.getValue();
                    // output is nullable only if both inputs are
                    final boolean nullable = type.isNullable() && type1.isNullable();
                    RelDataType currentType = type;
                    final RelDataType type2 =
                            requireNonNull(
                                    SqlTypeUtil.leastRestrictiveForComparison(
                                            typeFactory, type, type1),
                                    () ->
                                            "leastRestrictiveForComparison for types "
                                                    + currentType
                                                    + " and "
                                                    + type1);
                    // ----- FLINK MODIFICATION BEGIN -----
                    selectItem =
                            SqlStdOperatorTable.AS.createCall(
                                    SqlParserPos.ZERO,
                                    SqlStdOperatorTable.COALESCE.createCall(
                                            SqlParserPos.ZERO,
                                            maybeCast(stripAs(selectItem), type, type2),
                                            maybeCast(stripAs(selectItem1), type1, type2)),
                                    new SqlIdentifier(name, SqlParserPos.ZERO));
                    // ----- FLINK MODIFICATION END -----
                    type = typeFactory.createTypeWithNullability(type2, nullable);
                }
                fields.add(name, type);
                selectItems.add(selectItem);
            }
        }
    }

    // ~ Enums ------------------------------------------------------------------

    /** Validation status. */
    public enum Status {
        /** Validation has not started for this scope. */
        UNVALIDATED,

        /** Validation is in progress for this scope. */
        IN_PROGRESS,

        /** Validation has completed (perhaps unsuccessfully). */
        VALID
    }

    /** Allows {@link #clauseScopes} to have multiple values per SELECT. */
    private enum Clause {
        WHERE,
        GROUP_BY,
        SELECT,
        MEASURE,
        ORDER,
        CURSOR,
        HAVING,
        QUALIFY;

        /**
         * Determines if the extender should replace aliases with expanded values. For example:
         *
         * <blockquote>
         *
         * <pre>{@code
         * SELECT a + a as twoA
         * GROUP BY twoA
         * }</pre>
         *
         * </blockquote>
         *
         * <p>turns into
         *
         * <blockquote>
         *
         * <pre>{@code
         * SELECT a + a as twoA
         * GROUP BY a + a
         * }</pre>
         *
         * </blockquote>
         *
         * <p>This is determined both by the clause and the config.
         *
         * @param config The configuration
         * @return Whether we should replace the alias with its expanded value
         */
        boolean shouldReplaceAliases(Config config) {
            switch (this) {
                case GROUP_BY:
                    return config.conformance().isGroupByAlias();

                case HAVING:
                    return config.conformance().isHavingAlias();

                case QUALIFY:
                    return true;

                default:
                    throw Util.unexpected(this);
            }
        }
    }
}
