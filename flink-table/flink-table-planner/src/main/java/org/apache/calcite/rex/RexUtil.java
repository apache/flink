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
package org.apache.calcite.rex;

import org.apache.flink.table.planner.calcite.RexTableArgCall;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Range;
import org.apache.calcite.DataContexts;
import org.apache.calcite.linq4j.function.Predicate1;
import org.apache.calcite.plan.PlanTooComplexError;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptPredicateList;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelCollation;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Calc;
import org.apache.calcite.rel.core.CorrelationId;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeFamily;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexTableInputRef.RelTableRef;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.sql.validate.SqlValidatorUtil;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.ControlFlowException;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.calcite.util.Litmus;
import org.apache.calcite.util.NumberUtil;
import org.apache.calcite.util.Pair;
import org.apache.calcite.util.RangeSets;
import org.apache.calcite.util.Sarg;
import org.apache.calcite.util.Util;
import org.apache.calcite.util.mapping.Mappings;
import org.apiguardian.api.API;
import org.jspecify.annotations.Nullable;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;
import static org.apache.calcite.rel.type.RelDataType.PRECISION_NOT_SPECIFIED;

/**
 * Default implementation of {@link org.apache.calcite.rex.RexUtil}, the class was copied over
 * because of Flink modifications.
 *
 * <p>FLINK modifications (backport of CALCITE-6764): Line 2488~2492
 */
public class RexUtil {

    /** Executor for a bit of constant reduction. The user can pass in another executor. */
    public static final RexExecutor EXECUTOR = new RexExecutorImpl(DataContexts.EMPTY);

    /** Finds calls to the {@link org.apache.calcite.sql.fun.SqlInternalOperators#M2V} function. */
    public static final RexFinder M2V_FINDER = find(SqlKind.M2V);

    private RexUtil() {}

    // ~ Methods ----------------------------------------------------------------

    /**
     * Returns a guess for the selectivity of an expression.
     *
     * @param exp expression of interest, or null for none (implying a selectivity of 1.0)
     * @return guessed selectivity
     */
    public static double getSelectivity(@Nullable RexNode exp) {
        if ((exp == null) || exp.isAlwaysTrue()) {
            return 1d;
        }
        return 0.1d;
    }

    /**
     * Generates a cast from one row type to another.
     *
     * @param rexBuilder RexBuilder to use for constructing casts
     * @param lhsRowType target row type
     * @param rhsRowType source row type; fields must be 1-to-1 with lhsRowType, in same order
     * @return cast expressions
     */
    public static List<RexNode> generateCastExpressions(
            RexBuilder rexBuilder, RelDataType lhsRowType, RelDataType rhsRowType) {
        final List<RelDataTypeField> fieldList = rhsRowType.getFieldList();
        int n = fieldList.size();
        assert n == lhsRowType.getFieldCount()
                : "field count: lhs [" + lhsRowType + "] rhs [" + rhsRowType + "]";
        List<RexNode> rhsExps = new ArrayList<>();
        for (RelDataTypeField field : fieldList) {
            rhsExps.add(rexBuilder.makeInputRef(field.getType(), field.getIndex()));
        }
        return generateCastExpressions(rexBuilder, lhsRowType, rhsExps);
    }

    /**
     * Generates a cast for a row type.
     *
     * @param rexBuilder RexBuilder to use for constructing casts
     * @param lhsRowType target row type
     * @param rhsExps expressions to be cast
     * @return cast expressions
     */
    public static List<RexNode> generateCastExpressions(
            RexBuilder rexBuilder, RelDataType lhsRowType, List<RexNode> rhsExps) {
        List<RelDataTypeField> lhsFields = lhsRowType.getFieldList();
        List<RexNode> castExps = new ArrayList<>();
        for (Pair<RelDataTypeField, RexNode> pair : Pair.zip(lhsFields, rhsExps, true)) {
            RelDataTypeField lhsField = pair.left;
            RelDataType lhsType = lhsField.getType();
            final RexNode rhsExp = pair.right;
            RelDataType rhsType = rhsExp.getType();
            if (lhsType.equals(rhsType)) {
                castExps.add(rhsExp);
            } else {
                castExps.add(rexBuilder.makeCast(lhsType, rhsExp, true, false));
            }
        }
        return castExps;
    }

    /**
     * Returns whether a node represents the NULL value.
     *
     * <p>Examples:
     *
     * <ul>
     *   <li>For {@link org.apache.calcite.rex.RexLiteral} Unknown, returns false.
     *   <li>For <code>CAST(NULL AS <i>type</i>)</code>, returns true if <code>
     * allowCast</code> is true, false otherwise.
     *   <li>For <code>CAST(CAST(NULL AS <i>type</i>) AS <i>type</i>))</code>, returns false.
     * </ul>
     */
    public static boolean isNullLiteral(RexNode node, boolean allowCast) {
        if (node instanceof RexLiteral) {
            RexLiteral literal = (RexLiteral) node;
            if (literal.getTypeName() == SqlTypeName.NULL) {
                assert null == literal.getValue();
                return true;
            } else {
                // We don't regard UNKNOWN -- SqlLiteral(null,Boolean) -- as
                // NULL.
                return false;
            }
        }
        if (allowCast) {
            if (node.isA(SqlKind.CAST)) {
                RexCall call = (RexCall) node;
                // node is "CAST(NULL as type)"
                return isNullLiteral(call.operands.get(0), false);
            }
        }
        return false;
    }

    /**
     * Returns whether a node represents the NULL value or a series of nested {@code CAST(NULL AS
     * type)} calls. For example: <code>isNull(CAST(CAST(NULL as INTEGER) AS VARCHAR(1)))</code>
     * returns {@code true}.
     */
    public static boolean isNull(RexNode expr) {
        switch (expr.getKind()) {
            case LITERAL:
                return ((RexLiteral) expr).getValue2() == null;
            case CAST:
                return isNull(((RexCall) expr).operands.get(0));
            default:
                return false;
        }
    }

    /** Returns whether a node represents a {@link SqlTypeName#SYMBOL} literal. */
    public static boolean isSymbolLiteral(RexNode expr) {
        switch (expr.getKind()) {
            case LITERAL:
                return ((RexLiteral) expr).getTypeName() == SqlTypeName.SYMBOL;
            case CAST:
                return isSymbolLiteral(((RexCall) expr).operands.get(0));
            default:
                return false;
        }
    }

    /**
     * Returns whether a node represents a literal.
     *
     * <p>Examples:
     *
     * <ul>
     *   <li>For <code>CAST(literal AS <i>type</i>)</code>, returns true if <code>
     * allowCast</code> is true, false otherwise.
     *   <li>For <code>CAST(CAST(literal AS <i>type</i>) AS <i>type</i>))</code>, returns false.
     * </ul>
     *
     * @param node The node, never null.
     * @param allowCast whether to regard CAST(literal) as a literal
     * @return Whether the node is a literal
     */
    public static boolean isLiteral(RexNode node, boolean allowCast) {
        requireNonNull(node, "node");
        if (node.isA(SqlKind.LITERAL)) {
            return true;
        }
        if (allowCast) {
            if (node.isA(SqlKind.CAST)) {
                RexCall call = (RexCall) node;
                // node is "CAST(literal as type)"
                return isLiteral(call.operands.get(0), false);
            }
        }
        return false;
    }

    /**
     * Returns whether every expression in a list is a literal.
     *
     * @param expressionOperands list of expressions to check
     * @return true if every expression from the specified list is literal.
     */
    public static boolean allLiterals(List<RexNode> expressionOperands) {
        for (RexNode rexNode : expressionOperands) {
            if (!isLiteral(rexNode, true)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Returns whether a node represents an input reference or field access.
     *
     * @param node The node, never null.
     * @param allowCast whether to regard CAST(x) as true
     * @return Whether the node is a reference or access
     */
    public static boolean isReferenceOrAccess(RexNode node, boolean allowCast) {
        requireNonNull(node, "node");
        if (node instanceof RexInputRef || node instanceof RexFieldAccess) {
            return true;
        }
        if (allowCast) {
            if (node.isA(SqlKind.CAST)) {
                RexCall call = (RexCall) node;
                return isReferenceOrAccess(call.operands.get(0), false);
            }
        }
        return false;
    }

    /**
     * Returns whether an expression is a cast just for the purposes of nullability, not changing
     * any other aspect of the type.
     */
    public static boolean isNullabilityCast(RelDataTypeFactory typeFactory, RexNode node) {
        switch (node.getKind()) {
            case CAST:
                final RexCall call = (RexCall) node;
                final RexNode arg0 = call.getOperands().get(0);
                return SqlTypeUtil.equalSansNullability(
                        typeFactory, arg0.getType(), call.getType());
            default:
                break;
        }
        return false;
    }

    /**
     * Removes any casts that change nullability but not type.
     *
     * <p>For example, {@code CAST(1 = 0 AS BOOLEAN)} becomes {@code 1 = 0}.
     */
    public static RexNode removeNullabilityCast(RelDataTypeFactory typeFactory, RexNode node) {
        while (isNullabilityCast(typeFactory, node)) {
            node = ((RexCall) node).operands.get(0);
        }
        return node;
    }

    /**
     * Removes any casts.
     *
     * <p>For example, {@code CAST('1' AS INTEGER)} becomes {@code '1'}.
     */
    public static RexNode removeCast(RexNode e) {
        for (; ; ) {
            switch (e.getKind()) {
                case CAST:
                    e = ((RexCall) e).operands.get(0);
                    break;
                default:
                    return e;
            }
        }
    }

    /**
     * Creates a map containing each (e, constant) pair that occurs within a predicate list.
     *
     * @param clazz Class of expression that is considered constant
     * @param rexBuilder Rex builder
     * @param predicates Predicate list
     * @param <C> what to consider a constant: {@link RexLiteral} to use a narrow definition of
     *     constant, or {@link RexNode} to use {@link RexUtil#isConstant(RexNode)}
     * @return Map from values to constants
     */
    public static <C extends RexNode> ImmutableMap<RexNode, C> predicateConstants(
            Class<C> clazz, RexBuilder rexBuilder, List<RexNode> predicates) {
        // We cannot use an ImmutableMap.Builder here. If there are multiple entries
        // with the same key (e.g. "WHERE deptno = 1 AND deptno = 2"), it doesn't
        // matter which we take, so the latter will replace the former.
        // The basic idea is to find all the pairs of RexNode = RexLiteral
        // (1) If 'predicates' contain a non-EQUALS, we bail out.
        // (2) It is OK if a RexNode is equal to the same RexLiteral several times,
        // (e.g. "WHERE deptno = 1 AND deptno = 1")
        // (3) It will return false if there are inconsistent constraints (e.g.
        // "WHERE deptno = 1 AND deptno = 2")
        final Map<RexNode, C> map = new HashMap<>();
        final Set<RexNode> excludeSet = new HashSet<>();
        for (RexNode predicate : predicates) {
            gatherConstraints(clazz, predicate, map, excludeSet, rexBuilder);
        }
        final ImmutableMap.Builder<RexNode, C> builder = ImmutableMap.builder();
        for (Map.Entry<RexNode, C> entry : map.entrySet()) {
            RexNode rexNode = entry.getKey();
            if (!overlap(rexNode, excludeSet)) {
                builder.put(rexNode, entry.getValue());
            }
        }
        return builder.build();
    }

    private static boolean overlap(RexNode rexNode, Set<RexNode> set) {
        if (rexNode instanceof RexCall) {
            for (RexNode r : ((RexCall) rexNode).getOperands()) {
                if (overlap(r, set)) {
                    return true;
                }
            }
            return false;
        } else {
            return set.contains(rexNode);
        }
    }

    /** Tries to decompose the RexNode which is a RexCall into non-literal RexNodes. */
    private static void decompose(Set<RexNode> set, RexNode rexNode) {
        if (rexNode instanceof RexCall) {
            for (RexNode r : ((RexCall) rexNode).getOperands()) {
                decompose(set, r);
            }
        } else if (!(rexNode instanceof RexLiteral)) {
            set.add(rexNode);
        }
    }

    private static <C extends RexNode> void gatherConstraints(
            Class<C> clazz,
            RexNode predicate,
            Map<RexNode, C> map,
            Set<RexNode> excludeSet,
            RexBuilder rexBuilder) {
        final RexNode left;
        final RexNode right;
        switch (predicate.getKind()) {
            case EQUALS:
            case IS_NOT_DISTINCT_FROM:
                left = ((RexCall) predicate).getOperands().get(0);
                right = ((RexCall) predicate).getOperands().get(1);
                break;

            case IS_NULL:
                left = ((RexCall) predicate).getOperands().get(0);
                if (!left.getType().isNullable()) {
                    // There's no sense in inferring $0=null when $0 is not nullable
                    return;
                }
                right = rexBuilder.makeNullLiteral(left.getType());
                break;

            default:
                decompose(excludeSet, predicate);
                return;
        }
        // Note that literals are immutable too, and they can only be compared
        // through values.
        gatherConstraint(clazz, left, right, map, excludeSet, rexBuilder);
        gatherConstraint(clazz, right, left, map, excludeSet, rexBuilder);
    }

    private static <C extends RexNode> void gatherConstraint(
            Class<C> clazz,
            RexNode left,
            RexNode right,
            Map<RexNode, C> map,
            Set<RexNode> excludeSet,
            RexBuilder rexBuilder) {
        if (!clazz.isInstance(right)) {
            return;
        }
        if (!isConstant(right)) {
            return;
        }
        C constant = clazz.cast(right);
        if (excludeSet.contains(left)) {
            return;
        }
        final C existedValue = map.get(left);
        if (existedValue == null) {
            switch (left.getKind()) {
                case CAST:
                    // Convert "CAST(c) = literal" to "c = literal", as long as it is a
                    // widening cast.
                    final RexNode operand = ((RexCall) left).getOperands().get(0);
                    if (canAssignFrom(
                            left.getType(), operand.getType(), rexBuilder.getTypeFactory())) {
                        final RexNode castRight = rexBuilder.makeCast(operand.getType(), constant);
                        if (castRight instanceof RexLiteral) {
                            left = operand;
                            constant = clazz.cast(castRight);
                        }
                    }
                    break;
                default:
                    break;
            }
            map.put(left, constant);
        } else {
            if (existedValue instanceof RexLiteral
                    && constant instanceof RexLiteral
                    && !Objects.equals(
                            ((RexLiteral) existedValue).getValue(),
                            ((RexLiteral) constant).getValue())) {
                // we found conflicting values, e.g. left = 10 and left = 20
                map.remove(left);
                excludeSet.add(left);
            }
        }
    }

    /**
     * Returns whether a value of {@code type2} can be assigned to a variable of {@code type1}.
     *
     * <p>For example:
     *
     * <ul>
     *   <li>{@code canAssignFrom(BIGINT, TINYINT)} returns {@code true}
     *   <li>{@code canAssignFrom(TINYINT, BIGINT)} returns {@code false}
     *   <li>{@code canAssignFrom(BIGINT, VARCHAR)} returns {@code false}
     * </ul>
     */
    private static boolean canAssignFrom(
            RelDataType type1, RelDataType type2, RelDataTypeFactory typeFactory) {
        final SqlTypeName name1 = type1.getSqlTypeName();
        final SqlTypeName name2 = type2.getSqlTypeName();
        final RelDataType type1Final = type1;
        SqlTypeFamily family =
                requireNonNull(
                        name1.getFamily(),
                        () ->
                                "SqlTypeFamily is null for type "
                                        + type1Final
                                        + ", SqlTypeName "
                                        + name1);
        if (family == name2.getFamily()) {
            switch (family) {
                case NUMERIC:
                    if (SqlTypeUtil.isExactNumeric(type1) && SqlTypeUtil.isExactNumeric(type2)) {
                        int precision1;
                        int scale1;
                        if (name1 == SqlTypeName.DECIMAL) {
                            type1 = typeFactory.decimalOf(type1);
                            precision1 = type1.getPrecision();
                            scale1 = type1.getScale();
                        } else {
                            precision1 = typeFactory.getTypeSystem().getMaxPrecision(name1);
                            scale1 = typeFactory.getTypeSystem().getMaxScale(name1);
                        }
                        int precision2;
                        int scale2;
                        if (name2 == SqlTypeName.DECIMAL) {
                            type2 = typeFactory.decimalOf(type2);
                            precision2 = type2.getPrecision();
                            scale2 = type2.getScale();
                        } else {
                            precision2 = typeFactory.getTypeSystem().getMaxPrecision(name2);
                            scale2 = typeFactory.getTypeSystem().getMaxScale(name2);
                        }
                        return precision1 >= precision2 && scale1 >= scale2;
                    } else if (SqlTypeUtil.isApproximateNumeric(type1)
                            && SqlTypeUtil.isApproximateNumeric(type2)) {
                        return type1.getPrecision() >= type2.getPrecision()
                                && type1.getScale() >= type2.getScale();
                    }
                    break;
                default:
                    // getPrecision() will return:
                    // - number of decimal digits for fractional seconds for datetime types
                    // - length in characters for character types
                    // - length in bytes for binary types
                    // - RelDataType.PRECISION_NOT_SPECIFIED (-1) if not applicable for this type
                    return type1.getPrecision() >= type2.getPrecision();
            }
        }
        return false;
    }

    /**
     * Returns the number of nodes (including leaves) in a list of expressions.
     *
     * @see RexNode#nodeCount()
     */
    public static int nodeCount(List<? extends RexNode> nodes) {
        return nodeCount(0, nodes);
    }

    static int nodeCount(int n, List<? extends RexNode> nodes) {
        for (RexNode operand : nodes) {
            n += operand.nodeCount();
        }
        return n;
    }

    /** Returns a visitor that finds nodes of a given {@link SqlKind}. */
    public static RexFinder find(final SqlKind kind) {
        return new RexFinder() {
            @Override
            public Void visitCall(RexCall call) {
                if (call.getKind() == kind) {
                    throw Util.FoundOne.NULL;
                }
                return super.visitCall(call);
            }
        };
    }

    /** Returns a visitor that finds nodes of given {@link SqlKind}s. */
    public static RexFinder find(final Set<SqlKind> kinds) {
        return new RexFinder() {
            @Override
            public Void visitCall(RexCall call) {
                if (kinds.contains(call.getKind())) {
                    throw Util.FoundOne.NULL;
                }
                return super.visitCall(call);
            }
        };
    }

    /** Returns a visitor that finds a particular {@link RexInputRef}. */
    public static RexFinder find(final RexInputRef ref) {
        return new RexFinder() {
            @Override
            public Void visitInputRef(RexInputRef inputRef) {
                if (ref.equals(inputRef)) {
                    throw Util.FoundOne.NULL;
                }
                return super.visitInputRef(inputRef);
            }
        };
    }

    /** Expands all the calls to {@link SqlStdOperatorTable#SEARCH} in an expression. */
    public static RexNode expandSearch(
            RexBuilder rexBuilder, @Nullable RexProgram program, RexNode node) {
        return expandSearch(rexBuilder, program, node, -1);
    }

    /**
     * Expands calls to {@link SqlStdOperatorTable#SEARCH} whose complexity is greater than {@code
     * maxComplexity} in an expression.
     */
    public static RexNode expandSearch(
            RexBuilder rexBuilder, @Nullable RexProgram program, RexNode node, int maxComplexity) {
        return expandSearch(rexBuilder, program, node, maxComplexity, RexUnknownAs.UNKNOWN);
    }

    /**
     * Expands calls to {@link SqlStdOperatorTable#SEARCH} whose complexity is greater than {@code
     * maxComplexity} in an expression, treating UNKNOWN values as {@code unknownAs}.
     *
     * <p>When {@code unknownAs} is {@link RexUnknownAs#FALSE} (for example, in a {@code FILTER}
     * condition) the generated expression does not contain redundant {@code IS NOT NULL}
     * predicates, because comparisons against NULL evaluate to UNKNOWN, which is already treated as
     * FALSE.
     *
     * <p>The {@code unknownAs} context applies only to SEARCH calls used as predicates (possibly
     * below {@code AND} or {@code OR}). When the shuttle descends through {@code NOT} the context
     * is negated, preserving the null behavior of inner SEARCH calls; in any other context (where
     * the SEARCH result is used as a value, and FALSE and UNKNOWN are distinguishable) inner SEARCH
     * calls are expanded faithfully, as if {@code unknownAs} were {@link RexUnknownAs#UNKNOWN}.
     */
    public static RexNode expandSearch(
            RexBuilder rexBuilder,
            @Nullable RexProgram program,
            RexNode node,
            int maxComplexity,
            RexUnknownAs unknownAs) {
        return node.accept(searchShuttle(rexBuilder, program, maxComplexity, unknownAs));
    }

    /**
     * Creates a shuttle that expands calls to {@link SqlStdOperatorTable#SEARCH}.
     *
     * <p>If {@code maxComplexity} is non-negative, a {@link Sarg} whose complexity is greater than
     * {@code maxComplexity} is retained (not expanded); this gives a means to simplify simple
     * expressions such as {@code x IS NULL} or {@code x > 10} while keeping more complex
     * expressions such as {@code x IN (3, 5, 7) OR x IS NULL} as a Sarg.
     */
    public static RexShuttle searchShuttle(
            RexBuilder rexBuilder, @Nullable RexProgram program, int maxComplexity) {
        return searchShuttle(rexBuilder, program, maxComplexity, RexUnknownAs.UNKNOWN);
    }

    /**
     * Creates a shuttle that expands calls to {@link SqlStdOperatorTable#SEARCH}, treating UNKNOWN
     * values as {@code unknownAs}.
     *
     * @see #expandSearch(RexBuilder, RexProgram, RexNode, int, RexUnknownAs)
     */
    public static RexShuttle searchShuttle(
            RexBuilder rexBuilder,
            @Nullable RexProgram program,
            int maxComplexity,
            RexUnknownAs unknownAs) {
        return new SearchExpandingShuttle(program, rexBuilder, maxComplexity, unknownAs);
    }

    public static <C extends Comparable<C>> RexNode sargRef(
            SqlParserPos pos,
            RexBuilder rexBuilder,
            RexNode ref,
            Sarg<C> sarg,
            RelDataType type,
            RexUnknownAs unknownAs) {
        if (sarg.isAll() || sarg.isNone()) {
            return simpleSarg(pos, rexBuilder, ref, sarg, unknownAs);
        }
        final List<RexNode> orList = new ArrayList<>();
        if (sarg.nullAs == RexUnknownAs.TRUE
                && (unknownAs != RexUnknownAs.TRUE || sarg.rangeSet.isEmpty())) {
            // If unknownAs is TRUE, the comparisons yield UNKNOWN for a NULL ref,
            // which is treated as TRUE; 'IS NULL' would be redundant. The 'IS NULL'
            // disjunct is still required if the range set is empty, for it is the
            // only way to match NULL.
            orList.add(rexBuilder.makeCall(pos, SqlStdOperatorTable.IS_NULL, ref));
        }
        if (sarg.isPoints()) {
            // Generate 'ref = value1 OR ... OR ref = valueN'
            sarg.rangeSet
                    .asRanges()
                    .forEach(
                            range ->
                                    orList.add(
                                            rexBuilder.makeCall(
                                                    pos,
                                                    SqlStdOperatorTable.EQUALS,
                                                    ref,
                                                    rexBuilder.makeLiteral(
                                                            range.lowerEndpoint(),
                                                            type,
                                                            true,
                                                            true))));
        } else if (sarg.isComplementedPoints()) {
            // Generate 'ref <> value1 AND ... AND ref <> valueN'
            final List<RexNode> list =
                    sarg.rangeSet.complement().asRanges().stream()
                            .map(
                                    range ->
                                            rexBuilder.makeCall(
                                                    pos,
                                                    SqlStdOperatorTable.NOT_EQUALS,
                                                    ref,
                                                    rexBuilder.makeLiteral(
                                                            range.lowerEndpoint(),
                                                            type,
                                                            true,
                                                            true)))
                            .collect(toImmutableList());
            orList.add(composeConjunction(rexBuilder, list));
        } else {
            final RangeSets.Consumer<C> consumer =
                    new RangeToRex<>(pos, ref, orList, rexBuilder, type);
            RangeSets.forEach(sarg.rangeSet, consumer);
        }
        RexNode node = composeDisjunction(rexBuilder, orList);
        if (sarg.nullAs == RexUnknownAs.FALSE && unknownAs != RexUnknownAs.FALSE) {
            // If unknownAs is FALSE, the comparison yields UNKNOWN for a NULL ref,
            // which is treated as FALSE; 'IS NOT NULL' would be redundant.
            node =
                    rexBuilder.makeCall(
                            pos,
                            SqlStdOperatorTable.AND,
                            rexBuilder.makeCall(pos, SqlStdOperatorTable.IS_NOT_NULL, ref),
                            node);
        }
        return node;
    }

    /**
     * Create a sargRef object.
     *
     * @deprecated Use {@link RexUtil#sargRef(SqlParserPos, RexBuilder, RexNode, Sarg, RelDataType,
     *     RexUnknownAs)}.
     */
    public static <C extends Comparable<C>> RexNode sargRef(
            RexBuilder rexBuilder,
            RexNode ref,
            Sarg<C> sarg,
            RelDataType type,
            RexUnknownAs unknownAs) {
        return sargRef(SqlParserPos.ZERO, rexBuilder, ref, sarg, type, unknownAs);
    }

    /**
     * Expands an 'all' or 'none' sarg.
     *
     * @deprecated Use {@link RexUtil#simpleSarg(SqlParserPos, RexBuilder, RexNode, Sarg,
     *     RexUnknownAs)}
     */
    public static <C extends Comparable<C>> RexNode simpleSarg(
            RexBuilder rexBuilder, RexNode ref, Sarg<C> sarg, RexUnknownAs unknownAs) {
        return simpleSarg(SqlParserPos.ZERO, rexBuilder, ref, sarg, unknownAs);
    }

    /** Expands an 'all' or 'none' sarg. */
    public static <C extends Comparable<C>> RexNode simpleSarg(
            SqlParserPos pos,
            RexBuilder rexBuilder,
            RexNode ref,
            Sarg<C> sarg,
            RexUnknownAs unknownAs) {
        assert sarg.isAll() || sarg.isNone();
        final RexUnknownAs nullAs = sarg.nullAs == RexUnknownAs.UNKNOWN ? unknownAs : sarg.nullAs;
        if (sarg.isAll()) {
            switch (nullAs) {
                case TRUE:
                    return rexBuilder.makeLiteral(true);
                case FALSE:
                    return rexBuilder.makeCall(pos, SqlStdOperatorTable.IS_NOT_NULL, ref);
                case UNKNOWN:
                    // "x IS NOT NULL OR UNKNOWN"
                    return rexBuilder.makeCall(
                            pos,
                            SqlStdOperatorTable.OR,
                            rexBuilder.makeCall(pos, SqlStdOperatorTable.IS_NOT_NULL, ref),
                            rexBuilder.makeNullLiteral(
                                    rexBuilder.typeFactory.createSqlType(SqlTypeName.BOOLEAN)));
            }
        }
        if (sarg.isNone()) {
            switch (nullAs) {
                case TRUE:
                    return rexBuilder.makeCall(pos, SqlStdOperatorTable.IS_NULL, ref);
                case FALSE:
                    return rexBuilder.makeLiteral(false);
                case UNKNOWN:
                    // "CASE WHEN x IS NULL THEN UNKNOWN ELSE FALSE END", or "x <> x"
                    return rexBuilder.makeCall(pos, SqlStdOperatorTable.NOT_EQUALS, ref, ref);
            }
        }
        throw new AssertionError();
    }

    private static RexNode deref(@Nullable RexProgram program, RexNode node) {
        while (node instanceof RexLocalRef) {
            node = requireNonNull(program, "program").getExprList().get(((RexLocalRef) node).index);
        }
        return node;
    }

    /** Walks over an expression and determines whether it is constant. */
    static class ConstantFinder implements RexVisitor<Boolean> {
        static final ConstantFinder INSTANCE = new ConstantFinder();

        @Override
        public Boolean visitLiteral(RexLiteral literal) {
            return true;
        }

        @Override
        public Boolean visitInputRef(RexInputRef inputRef) {
            return false;
        }

        @Override
        public Boolean visitLocalRef(RexLocalRef localRef) {
            return false;
        }

        @Override
        public Boolean visitOver(RexOver over) {
            return false;
        }

        @Override
        public Boolean visitSubQuery(RexSubQuery subQuery) {
            return false;
        }

        @Override
        public Boolean visitTableInputRef(RexTableInputRef ref) {
            return false;
        }

        @Override
        public Boolean visitPatternFieldRef(RexPatternFieldRef fieldRef) {
            return false;
        }

        @Override
        public Boolean visitCorrelVariable(RexCorrelVariable correlVariable) {
            // Correlating variables change when there is an internal restart.
            // Not good enough for our purposes.
            return false;
        }

        @Override
        public Boolean visitDynamicParam(RexDynamicParam dynamicParam) {
            // Dynamic parameters are constant WITHIN AN EXECUTION, so that's
            // good enough.
            return true;
        }

        @Override
        public Boolean visitCall(RexCall call) {
            // Constant if operator meets the following conditions:
            // 1. It is deterministic;
            // 2. All its operands are constant.
            return call.getOperator().isDeterministic()
                    && RexVisitorImpl.visitArrayAnd(this, call.getOperands());
        }

        @Override
        public Boolean visitRangeRef(RexRangeRef rangeRef) {
            return false;
        }

        @Override
        public Boolean visitFieldAccess(RexFieldAccess fieldAccess) {
            // "<expr>.FIELD" is constant iff "<expr>" is constant.
            return fieldAccess.getReferenceExpr().accept(this);
        }

        @Override
        public Boolean visitLambda(RexLambda lambda) {
            return false;
        }

        @Override
        public Boolean visitLambdaRef(RexLambdaRef lambdaRef) {
            return false;
        }

        @Override
        public Boolean visitNodeAndFieldIndex(RexNodeAndFieldIndex nodeAndFieldIndex) {
            return false;
        }
    }

    /**
     * Returns whether node is made up of constants.
     *
     * @param node Node to inspect
     * @return true if node is made up of constants, false otherwise
     */
    public static boolean isConstant(RexNode node) {
        return node.accept(ConstantFinder.INSTANCE);
    }

    /**
     * Returns whether a given expression is deterministic.
     *
     * @param e Expression
     * @return true if tree result is deterministic, false otherwise
     */
    public static boolean isDeterministic(RexNode e) {
        try {
            RexVisitor<@Nullable Void> visitor =
                    new RexVisitorImpl<@Nullable Void>(true) {
                        @Override
                        public Void visitCall(RexCall call) {
                            if (!call.getOperator().isDeterministic()) {
                                throw Util.FoundOne.NULL;
                            }
                            return super.visitCall(call);
                        }
                    };
            e.accept(visitor);
            return true;
        } catch (Util.FoundOne ex) {
            Util.swallow(ex, null);
            return false;
        }
    }

    /** Returns whether an expression contains a dynamic function. */
    public static boolean containsDynamicFunction(RexNode e) {
        try {
            e.accept(
                    new RexVisitorImpl<@Nullable Void>(true) {
                        @Override
                        public Void visitCall(RexCall call) {
                            if (call.getOperator().isDynamicFunction()) {
                                throw Util.FoundOne.NULL;
                            }
                            return super.visitCall(call);
                        }
                    });
            return false;
        } catch (Util.FoundOne ex) {
            Util.swallow(ex, null);
            return true;
        }
    }

    /** Returns whether an expression contains a dynamic parameter. */
    public static boolean containsDynamicParam(RexNode e) {
        try {
            e.accept(
                    new RexVisitorImpl<@Nullable Void>(true) {
                        @Override
                        public Void visitDynamicParam(RexDynamicParam dynamicParam) {
                            throw Util.FoundOne.NULL;
                        }
                    });
            return false;
        } catch (Util.FoundOne ex) {
            Util.swallow(ex, null);
            return true;
        }
    }

    /** Converts a FETCH expression result to its validated canonical representation. */
    public static BigDecimal validateFetchValue(@Nullable Number value) {
        return validateOffsetFetchValue(value, "FETCH");
    }

    /**
     * Creates the FETCH needed when OFFSET and FETCH are pushed into an input.
     *
     * <p>Enumerable execution rounds OFFSET and FETCH independently to whole row counts. Therefore,
     * the input must fetch {@code CEIL(offset) + CEIL(fetch)} rows rather than {@code CEIL(offset +
     * fetch)} rows. The latter can be one row smaller when both values have a fractional part.
     */
    public static RexNode makeOffsetFetchSum(RexBuilder rexBuilder, RexNode offset, RexNode fetch) {
        if (offset instanceof RexLiteral && fetch instanceof RexLiteral) {
            return rexBuilder.makeExactLiteral(
                    RexLiteral.bigDecimalValue(offset)
                            .setScale(0, RoundingMode.CEILING)
                            .add(
                                    RexLiteral.bigDecimalValue(fetch)
                                            .setScale(0, RoundingMode.CEILING)));
        }
        return rexBuilder.makeCall(
                SqlStdOperatorTable.PLUS, ceil(rexBuilder, offset), ceil(rexBuilder, fetch));
    }

    private static RexNode ceil(RexBuilder rexBuilder, RexNode node) {
        if (node instanceof RexLiteral) {
            return rexBuilder.makeExactLiteral(
                    RexLiteral.bigDecimalValue(node).setScale(0, RoundingMode.CEILING));
        }
        return rexBuilder.makeCall(SqlStdOperatorTable.CEIL, node);
    }

    /** Converts an OFFSET expression result to its validated canonical representation. */
    public static BigDecimal validateOffsetValue(@Nullable Number value) {
        return validateOffsetFetchValue(value, "OFFSET");
    }

    private static BigDecimal validateOffsetFetchValue(@Nullable Number value, String kind) {
        if (value == null) {
            throw new IllegalArgumentException(kind + " expression evaluated to NULL");
        }
        final BigDecimal decimal = NumberUtil.toBigDecimal(value);
        if (decimal.signum() < 0) {
            throw new IllegalArgumentException(
                    kind + " value " + value + " is out of range; expected a non-negative value");
        }
        return decimal;
    }

    /** Reduces a constant FETCH expression to a validated literal. */
    public static @Nullable RexLiteral reduceFetchToLiteral(RelOptCluster cluster, RexNode fetch) {
        return reduceOffsetFetchToLiteral(cluster, fetch, "FETCH");
    }

    /** Reduces a constant OFFSET expression to a validated literal. */
    public static @Nullable RexLiteral reduceOffsetToLiteral(
            RelOptCluster cluster, RexNode offset) {
        return reduceOffsetFetchToLiteral(cluster, offset, "OFFSET");
    }

    private static @Nullable RexLiteral reduceOffsetFetchToLiteral(
            RelOptCluster cluster, RexNode node, String kind) {
        final RexLiteral literal;
        if (node instanceof RexLiteral) {
            literal = (RexLiteral) node;
        } else {
            if (!isConstant(node)
                    || !isDeterministic(node)
                    || containsDynamicFunction(node)
                    || containsDynamicParam(node)) {
                return null;
            }
            final RexExecutor executor = Util.first(cluster.getPlanner().getExecutor(), EXECUTOR);
            final List<RexNode> reducedValues = new ArrayList<>(1);
            executor.reduce(
                    cluster.getRexBuilder(), Collections.singletonList(node), reducedValues);
            final RexNode reduced = reducedValues.get(0);
            if (!(reduced instanceof RexLiteral)) {
                return null;
            }
            literal = (RexLiteral) reduced;
        }
        validateOffsetFetchValue(literal.getValueAs(Number.class), kind);
        return literal;
    }

    public static List<RexNode> retainDeterministic(List<RexNode> list) {
        List<RexNode> conjunctions = new ArrayList<>();
        for (RexNode x : list) {
            if (isDeterministic(x)) {
                conjunctions.add(x);
            }
        }
        return conjunctions;
    }

    /**
     * Returns whether a given node contains a RexCall with a specified operator.
     *
     * @param operator Operator to look for
     * @param node a RexNode tree
     */
    public static @Nullable RexCall findOperatorCall(final SqlOperator operator, RexNode node) {
        try {
            RexVisitor<@Nullable Void> visitor =
                    new RexVisitorImpl<@Nullable Void>(true) {
                        @Override
                        public Void visitCall(RexCall call) {
                            if (call.getOperator().equals(operator)) {
                                throw new Util.FoundOne(call);
                            }
                            return super.visitCall(call);
                        }
                    };
            node.accept(visitor);
            return null;
        } catch (Util.FoundOne e) {
            Util.swallow(e, null);
            return (RexCall) e.getNode();
        }
    }

    /**
     * Returns whether a given tree contains any {link RexInputRef} nodes.
     *
     * @param node a RexNode tree
     */
    public static boolean containsInputRef(RexNode node) {
        try {
            RexVisitor<@Nullable Void> visitor =
                    new RexVisitorImpl<@Nullable Void>(true) {
                        @Override
                        public Void visitInputRef(RexInputRef inputRef) {
                            throw new Util.FoundOne(inputRef);
                        }

                        @Override
                        public Void visitCall(RexCall call) {
                            if (call instanceof RexTableArgCall) {
                                throw new Util.FoundOne(call);
                            }
                            return super.visitCall(call);
                        }
                    };
            node.accept(visitor);
            return false;
        } catch (Util.FoundOne e) {
            Util.swallow(e, null);
            return true;
        }
    }

    /**
     * Returns whether a given tree contains any {@link org.apache.calcite.rex.RexFieldAccess}
     * nodes.
     *
     * @param node a RexNode tree
     */
    public static boolean containsFieldAccess(RexNode node) {
        try {
            RexVisitor<@Nullable Void> visitor =
                    new RexVisitorImpl<@Nullable Void>(true) {
                        @Override
                        public Void visitFieldAccess(RexFieldAccess fieldAccess) {
                            throw new Util.FoundOne(fieldAccess);
                        }
                    };
            node.accept(visitor);
            return false;
        } catch (Util.FoundOne e) {
            Util.swallow(e, null);
            return true;
        }
    }

    /**
     * Determines whether a {@link RexCall} requires decimal expansion. It usually requires
     * expansion if it has decimal operands.
     *
     * <p>Exceptions to this rule are:
     *
     * <ul>
     *   <li>isNull doesn't require expansion
     *   <li>It's okay to cast decimals to and from char types
     *   <li>It's okay to cast nulls as decimals
     *   <li>Casts require expansion if their return type is decimal
     *   <li>Reinterpret casts can handle a decimal operand
     * </ul>
     *
     * @param expr expression possibly in need of expansion
     * @param recurse whether to check nested calls
     * @return whether the expression requires expansion
     * @deprecated Used only by {@link org.apache.calcite.rel.rules.ReduceDecimalsRule}, which is
     *     deprecated
     */
    @Deprecated // to be removed before 2.0
    public static boolean requiresDecimalExpansion(RexNode expr, boolean recurse) {
        if (!(expr instanceof RexCall)) {
            return false;
        }
        RexCall call = (RexCall) expr;

        boolean localCheck = true;
        switch (call.getKind()) {
            case REINTERPRET:
            case IS_NULL:
                localCheck = false;
                break;
            case CAST:
                RelDataType lhsType = call.getType();
                RelDataType rhsType = call.operands.get(0).getType();
                if (rhsType.getSqlTypeName() == SqlTypeName.NULL) {
                    return false;
                }
                if (SqlTypeUtil.inCharFamily(lhsType) || SqlTypeUtil.inCharFamily(rhsType)) {
                    localCheck = false;
                } else if (SqlTypeUtil.isDecimal(lhsType) && (lhsType != rhsType)) {
                    return true;
                }
                break;
            default:
                localCheck = call.getOperator().requiresDecimalExpansion();
        }

        if (localCheck) {
            if (SqlTypeUtil.isDecimal(call.getType())) {
                // NOTE jvs 27-Mar-2007: Depending on the type factory, the
                // result of a division may be decimal, even though both inputs
                // are integer.
                return true;
            }
            for (int i = 0; i < call.operands.size(); i++) {
                if (SqlTypeUtil.isDecimal(call.operands.get(i).getType())) {
                    return true;
                }
            }
        }
        return recurse && requiresDecimalExpansion(call.operands, true);
    }

    /**
     * Determines whether any operand of a set requires decimal expansion.
     *
     * @deprecated Used only by {@link org.apache.calcite.rel.rules.ReduceDecimalsRule}, which is
     *     deprecated
     */
    @Deprecated // to be removed before 2.0
    public static boolean requiresDecimalExpansion(List<RexNode> operands, boolean recurse) {
        for (RexNode operand : operands) {
            if (operand instanceof RexCall) {
                RexCall call = (RexCall) operand;
                if (requiresDecimalExpansion(call, recurse)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Returns whether a {@link RexProgram} contains expressions which require decimal expansion.
     *
     * @deprecated Used only by {@link org.apache.calcite.rel.rules.ReduceDecimalsRule}, which is
     *     deprecated
     */
    @Deprecated // to be removed before 2.0
    public static boolean requiresDecimalExpansion(RexProgram program, boolean recurse) {
        final List<RexNode> exprList = program.getExprList();
        for (RexNode expr : exprList) {
            if (requiresDecimalExpansion(expr, recurse)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns whether a REINTERPRET call performs an overflow check.
     *
     * @deprecated The REINTERPRET operator is deprecated
     */
    @Deprecated // to be removed before 2.0
    public static boolean canReinterpretOverflow(RexCall call) {
        assert call.isA(SqlKind.REINTERPRET) : "call is not a reinterpret";
        return call.operands.size() > 1;
    }

    /** Returns whether an array of expressions has any common sub-expressions. */
    public static boolean containNoCommonExprs(List<RexNode> exprs, Litmus litmus) {
        final ExpressionNormalizer visitor = new ExpressionNormalizer(false);
        for (RexNode expr : exprs) {
            try {
                expr.accept(visitor);
            } catch (ExpressionNormalizer.SubExprExistsException e) {
                Util.swallow(e, null);
                return litmus.fail(null);
            }
        }
        return litmus.succeed();
    }

    /**
     * Returns whether an array of expressions contains no forward references. That is, if
     * expression #i contains a {@link RexInputRef} referencing field i or greater.
     *
     * @param exprs Array of expressions
     * @param inputRowType Input row type
     * @param litmus What to do if an error is detected (there is a forward reference)
     * @return Whether there is a forward reference
     */
    public static boolean containNoForwardRefs(
            List<RexNode> exprs, RelDataType inputRowType, Litmus litmus) {
        final ForwardRefFinder visitor = new ForwardRefFinder(inputRowType);
        for (int i = 0; i < exprs.size(); i++) {
            RexNode expr = exprs.get(i);
            visitor.setLimit(i); // field cannot refer to self or later field
            try {
                expr.accept(visitor);
            } catch (ForwardRefFinder.IllegalForwardRefException e) {
                Util.swallow(e, null);
                return litmus.fail("illegal forward reference in {}", expr);
            }
        }
        return litmus.succeed();
    }

    /**
     * Returns whether an array of exp contains no aggregate function calls whose arguments are not
     * {@link RexInputRef}s.
     *
     * @param exprs Expressions
     * @param litmus Whether to assert if there is such a function call
     */
    static boolean containNoNonTrivialAggs(List<RexNode> exprs, Litmus litmus) {
        for (RexNode expr : exprs) {
            if (expr instanceof RexCall) {
                RexCall rexCall = (RexCall) expr;
                if (rexCall.getOperator() instanceof SqlAggFunction) {
                    for (RexNode operand : rexCall.operands) {
                        if (!(operand instanceof RexLocalRef) && !(operand instanceof RexLiteral)) {
                            return litmus.fail("contains non trivial agg: {}", operand);
                        }
                    }
                }
            }
        }
        return litmus.succeed();
    }

    /**
     * Returns whether a list of expressions contains complex expressions, that is, a call whose
     * arguments are not {@link RexVariable} (or a subtype such as {@link RexInputRef}) or {@link
     * RexLiteral}.
     */
    public static boolean containComplexExprs(List<RexNode> exprs) {
        for (RexNode expr : exprs) {
            if (expr instanceof RexCall) {
                for (RexNode operand : ((RexCall) expr).operands) {
                    if (!isAtomic(operand)) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    /**
     * Returns whether any of the given expression trees contains a {link RexTableInputRef} node.
     *
     * @param nodes a list of RexNode trees
     * @return true if at least one was found, otherwise false
     */
    public static boolean containsTableInputRef(List<RexNode> nodes) {
        for (RexNode e : nodes) {
            if (containsTableInputRef(e) != null) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns whether a given tree contains any {link RexTableInputRef} nodes.
     *
     * @param node a RexNode tree
     * @return first such node found or null if it there is no such node
     */
    public static @Nullable RexTableInputRef containsTableInputRef(RexNode node) {
        try {
            RexVisitor<@Nullable Void> visitor =
                    new RexVisitorImpl<@Nullable Void>(true) {
                        @Override
                        public Void visitTableInputRef(RexTableInputRef inputRef) {
                            throw new Util.FoundOne(inputRef);
                        }
                    };
            node.accept(visitor);
            return null;
        } catch (Util.FoundOne e) {
            Util.swallow(e, null);
            return (RexTableInputRef) e.getNode();
        }
    }

    public static boolean isAtomic(RexNode expr) {
        return (expr instanceof RexLiteral) || (expr instanceof RexVariable);
    }

    /**
     * Returns whether a {@link RexNode node} is a {@link RexCall call} to a given {@link
     * SqlOperator operator}.
     */
    public static boolean isCallTo(RexNode expr, SqlOperator op) {
        return (expr instanceof RexCall) && (((RexCall) expr).getOperator() == op);
    }

    /**
     * Creates a record type with anonymous field names.
     *
     * @param typeFactory Type factory
     * @param exprs Expressions
     * @return Record type
     */
    public static RelDataType createStructType(
            RelDataTypeFactory typeFactory, final List<RexNode> exprs) {
        return createStructType(typeFactory, exprs, null, null);
    }

    /**
     * Creates a record type with specified field names.
     *
     * <p>The array of field names may be null, or any of the names within it can be null. We
     * recommend using explicit names where possible, because it makes it much easier to figure out
     * the intent of fields when looking at planner output.
     *
     * @param typeFactory Type factory
     * @param exprs Expressions
     * @param names Field names, may be null, or elements may be null
     * @param suggester Generates alternative names if {@code names} is not null and its elements
     *     are not unique
     * @return Record type
     */
    public static RelDataType createStructType(
            RelDataTypeFactory typeFactory,
            final List<? extends RexNode> exprs,
            @Nullable List<? extends @Nullable String> names,
            SqlValidatorUtil.Suggester suggester) {
        if (names != null && suggester != null) {
            names =
                    SqlValidatorUtil.uniquify(
                            names, suggester, typeFactory.getTypeSystem().isSchemaCaseSensitive());
        }
        final RelDataTypeFactory.Builder builder = typeFactory.builder();
        for (int i = 0; i < exprs.size(); i++) {
            String name;
            if (names == null || (name = names.get(i)) == null) {
                name = "$f" + i;
            }
            builder.add(name, exprs.get(i).getType());
        }
        return builder.build();
    }

    @Deprecated // to be removed before 2.0
    public static RelDataType createStructType(
            RelDataTypeFactory typeFactory,
            final List<? extends RexNode> exprs,
            List<String> names) {
        return createStructType(typeFactory, exprs, names, null);
    }

    /**
     * Returns whether the type of an array of expressions is compatible with a struct type.
     *
     * @param exprs Array of expressions
     * @param type Type
     * @param litmus What to do if an error is detected (there is a mismatch)
     * @return Whether every expression has the same type as the corresponding member of the struct
     *     type
     * @see RelOptUtil#eq(String, RelDataType, String, RelDataType, org.apache.calcite.util.Litmus)
     */
    public static boolean compatibleTypes(List<RexNode> exprs, RelDataType type, Litmus litmus) {
        final List<RelDataTypeField> fields = type.getFieldList();
        if (exprs.size() != fields.size()) {
            return litmus.fail("rowtype mismatches expressions");
        }
        for (int i = 0; i < fields.size(); i++) {
            final RelDataType exprType = exprs.get(i).getType();
            final RelDataType fieldType = fields.get(i).getType();
            if (!RelOptUtil.eq("type1", exprType, "type2", fieldType, litmus)) {
                return litmus.fail(null);
            }
        }
        return litmus.succeed();
    }

    /**
     * Creates a key for {@link RexNode} which is the same as another key of another RexNode only if
     * the two have both the same type and textual representation. For example, "10" integer and
     * "10" bigint result in different keys.
     */
    public static Pair<RexNode, String> makeKey(RexNode expr) {
        return Pair.of(expr, expr.getType().getFullTypeString());
    }

    /**
     * Returns whether the leading edge of a given array of expressions is wholly {@link
     * RexInputRef} objects with types corresponding to the underlying datatype.
     */
    public static boolean containIdentity(
            List<? extends RexNode> exprs, RelDataType rowType, Litmus litmus) {
        final List<RelDataTypeField> fields = rowType.getFieldList();
        if (exprs.size() < fields.size()) {
            return litmus.fail("exprs/rowType length mismatch");
        }
        for (int i = 0; i < fields.size(); i++) {
            if (!(exprs.get(i) instanceof RexInputRef)) {
                return litmus.fail("expr[{}] is not a RexInputRef", i);
            }
            RexInputRef inputRef = (RexInputRef) exprs.get(i);
            if (inputRef.getIndex() != i) {
                return litmus.fail("expr[{}] has ordinal {}", i, inputRef.getIndex());
            }
            if (!RelOptUtil.eq(
                    "type1", exprs.get(i).getType(), "type2", fields.get(i).getType(), litmus)) {
                return litmus.fail(null);
            }
        }
        return litmus.succeed();
    }

    /** Returns whether a list of expressions projects the incoming fields. */
    public static boolean isIdentity(List<? extends RexNode> exps, RelDataType inputRowType) {
        return inputRowType.getFieldCount() == exps.size()
                && containIdentity(exps, inputRowType, Litmus.IGNORE);
    }

    /** As {@link #composeConjunction(RexBuilder, Iterable, boolean)} but never returns null. */
    public static RexNode composeConjunction(
            RexBuilder rexBuilder, Iterable<? extends @Nullable RexNode> nodes) {
        final RexNode e = composeConjunction(rexBuilder, nodes, false);
        return requireNonNull(e, "e");
    }

    /** Summarize the position of all the nodes as the sum of all the positions. */
    static SqlParserPos summarizePosition(Iterable<? extends @Nullable RexNode> nodes) {
        List<SqlParserPos> validPositions = new ArrayList<>();
        for (RexNode node : nodes) {
            if (node instanceof RexCall) {
                SqlParserPos position = ((RexCall) node).getParserPosition();
                if (!position.equals(SqlParserPos.ZERO)) {
                    validPositions.add(position);
                }
            }
        }
        return SqlParserPos.sum(validPositions);
    }

    /**
     * Converts a collection of expressions into an AND. If there are zero expressions, returns
     * TRUE. If there is one expression, returns just that expression. If any of the expressions are
     * FALSE, returns FALSE. Removes expressions that always evaluate to TRUE. Returns null only if
     * {@code nullOnEmpty} and expression is TRUE.
     */
    public static @Nullable RexNode composeConjunction(
            RexBuilder rexBuilder,
            Iterable<? extends @Nullable RexNode> nodes,
            boolean nullOnEmpty) {
        ImmutableList<RexNode> list = flattenAnd(nodes);
        switch (list.size()) {
            case 0:
                return nullOnEmpty ? null : rexBuilder.makeLiteral(true);
            case 1:
                return list.get(0);
            default:
                if (containsFalse(list)) {
                    return rexBuilder.makeLiteral(false);
                }
                final SqlParserPos pos = summarizePosition(nodes);
                return rexBuilder.makeCall(pos, SqlStdOperatorTable.AND, list);
        }
    }

    /**
     * Flattens a list of AND nodes.
     *
     * <p>Treats null nodes as literal TRUE (i.e. ignores them).
     */
    public static ImmutableList<RexNode> flattenAnd(Iterable<? extends @Nullable RexNode> nodes) {
        if (nodes instanceof Collection && ((Collection) nodes).isEmpty()) {
            // Optimize common case
            return ImmutableList.of();
        }
        final ImmutableList.Builder<RexNode> builder = ImmutableList.builder();
        final Set<RexNode> set = new HashSet<>(); // to eliminate duplicates
        for (RexNode node : nodes) {
            if (node != null) {
                addAnd(builder, set, node);
            }
        }
        return builder.build();
    }

    private static void addAnd(
            ImmutableList.Builder<RexNode> builder, Set<RexNode> digests, RexNode node) {
        // Use an explicit stack to avoid StackOverflowError on deeply nested ANDs
        // (e.g. CALCITE-5845)
        final Deque<RexNode> stack = new ArrayDeque<>();
        stack.push(node);
        while (!stack.isEmpty()) {
            final RexNode current = stack.pop();
            if (current.getKind() == SqlKind.AND) {
                final List<RexNode> operands = ((RexCall) current).getOperands();
                // Push in reverse order so that the leftmost operand is processed first
                for (int i = operands.size() - 1; i >= 0; i--) {
                    stack.push(operands.get(i));
                }
            } else {
                if (!current.isAlwaysTrue() && digests.add(current)) {
                    builder.add(current);
                }
            }
        }
    }

    /**
     * Converts a collection of expressions into an OR. If there are zero expressions, returns
     * FALSE. If there is one expression, returns just that expression. If any of the expressions
     * are TRUE, returns TRUE. Removes expressions that always evaluate to FALSE. Flattens
     * expressions that are ORs.
     */
    public static RexNode composeDisjunction(
            RexBuilder rexBuilder, Iterable<? extends RexNode> nodes) {
        final RexNode e = composeDisjunction(rexBuilder, nodes, false);
        return requireNonNull(e, "e");
    }

    /**
     * Converts a collection of expressions into an OR, optionally returning null if the list is
     * empty.
     */
    public static @Nullable RexNode composeDisjunction(
            RexBuilder rexBuilder, Iterable<? extends RexNode> nodes, boolean nullOnEmpty) {
        ImmutableList<RexNode> list = flattenOr(nodes);
        switch (list.size()) {
            case 0:
                return nullOnEmpty ? null : rexBuilder.makeLiteral(false);
            case 1:
                return list.get(0);
            default:
                if (containsTrue(list)) {
                    return rexBuilder.makeLiteral(true);
                }
                final SqlParserPos pos = summarizePosition(nodes);
                return rexBuilder.makeCall(pos, SqlStdOperatorTable.OR, list);
        }
    }

    /** Flattens a list of OR nodes. */
    public static ImmutableList<RexNode> flattenOr(Iterable<? extends RexNode> nodes) {
        if (nodes instanceof Collection && ((Collection<? extends RexNode>) nodes).isEmpty()) {
            // Optimize common case
            return ImmutableList.of();
        }
        final ImmutableList.Builder<RexNode> builder = ImmutableList.builder();
        final Set<RexNode> set = new HashSet<>(); // to eliminate duplicates
        for (RexNode node : nodes) {
            addOr(builder, set, node);
        }
        return builder.build();
    }

    private static void addOr(
            ImmutableList.Builder<RexNode> builder, Set<RexNode> set, RexNode node) {
        switch (node.getKind()) {
            case OR:
                for (RexNode operand : ((RexCall) node).getOperands()) {
                    addOr(builder, set, operand);
                }
                return;
            default:
                if (!node.isAlwaysFalse() && set.add(node)) {
                    builder.add(node);
                }
        }
    }

    /**
     * Applies a mapping to a collation list.
     *
     * @param mapping Mapping
     * @param collationList Collation list
     * @return collation list with mapping applied to each field
     */
    public static List<RelCollation> apply(
            Mappings.TargetMapping mapping, List<RelCollation> collationList) {
        final List<RelCollation> newCollationList = new ArrayList<>();
        for (RelCollation collation : collationList) {
            final List<RelFieldCollation> newFieldCollationList = new ArrayList<>();
            for (RelFieldCollation fieldCollation : collation.getFieldCollations()) {
                final RelFieldCollation newFieldCollation = apply(mapping, fieldCollation);
                if (newFieldCollation == null) {
                    // This field is not mapped. Stop here. The leading edge
                    // of the collation is still valid (although it's useless
                    // if it's empty).
                    break;
                }
                newFieldCollationList.add(newFieldCollation);
            }
            // Truncation to collations to their leading edge creates empty
            // and duplicate collations. Ignore these.
            if (!newFieldCollationList.isEmpty()) {
                final RelCollation newCollation = RelCollations.of(newFieldCollationList);
                if (!newCollationList.contains(newCollation)) {
                    newCollationList.add(newCollation);
                }
            }
        }

        // REVIEW: There might be redundant collations in the list. For example,
        // in {(x), (x, y)}, (x) is redundant because it is a leading edge of
        // another collation in the list. Could remove redundant collations.

        return newCollationList;
    }

    /**
     * Applies a mapping to a collation.
     *
     * @param mapping Mapping
     * @param collation Collation
     * @return collation with mapping applied
     */
    public static RelCollation apply(Mappings.TargetMapping mapping, RelCollation collation) {
        List<RelFieldCollation> fieldCollations =
                applyFields(mapping, collation.getFieldCollations());
        return fieldCollations.equals(collation.getFieldCollations())
                ? collation
                : RelCollations.of(fieldCollations);
    }

    /**
     * Applies a mapping to a field collation.
     *
     * <p>If the field is not mapped, returns null.
     *
     * @param mapping Mapping
     * @param fieldCollation Field collation
     * @return collation with mapping applied
     */
    public static @Nullable RelFieldCollation apply(
            Mappings.TargetMapping mapping, RelFieldCollation fieldCollation) {
        final int target = mapping.getTargetOpt(fieldCollation.getFieldIndex());
        if (target < 0) {
            return null;
        }
        return fieldCollation.withFieldIndex(target);
    }

    /**
     * Applies a mapping to a list of field collations.
     *
     * @param mapping Mapping
     * @param fieldCollations Field collations
     * @return collations with mapping applied
     */
    public static List<RelFieldCollation> applyFields(
            Mappings.TargetMapping mapping, List<RelFieldCollation> fieldCollations) {
        final List<RelFieldCollation> newFieldCollations = new ArrayList<>();
        for (RelFieldCollation fieldCollation : fieldCollations) {
            RelFieldCollation newFieldCollation = apply(mapping, fieldCollation);
            if (newFieldCollation == null) {
                break;
            }
            newFieldCollations.add(newFieldCollation);
        }
        return newFieldCollations;
    }

    /** Applies a mapping to an expression. */
    public static RexNode apply(Mappings.TargetMapping mapping, RexNode node) {
        return node.accept(RexPermuteInputsShuttle.of(mapping));
    }

    /** Applies a mapping to an iterable over expressions. */
    public static List<RexNode> apply(
            Mappings.TargetMapping mapping, Iterable<? extends RexNode> nodes) {
        return RexPermuteInputsShuttle.of(mapping).visitList(nodes);
    }

    /**
     * Applies a shuttle to an array of expressions. Creates a copy first.
     *
     * @param shuttle Shuttle
     * @param exprs Array of expressions
     */
    public static <T extends RexNode> T[] apply(RexVisitor<T> shuttle, T[] exprs) {
        T[] newExprs = exprs.clone();
        for (int i = 0; i < newExprs.length; i++) {
            final RexNode expr = newExprs[i];
            if (expr != null) {
                newExprs[i] = expr.accept(shuttle);
            }
        }
        return newExprs;
    }

    /**
     * Applies a visitor to an array of expressions and, if specified, a single expression.
     *
     * @param visitor Visitor
     * @param exprs Array of expressions
     * @param expr Single expression, may be null
     */
    public static void apply(
            RexVisitor<@Nullable Void> visitor, RexNode[] exprs, @Nullable RexNode expr) {
        for (RexNode e : exprs) {
            e.accept(visitor);
        }
        if (expr != null) {
            expr.accept(visitor);
        }
    }

    /**
     * Applies a visitor to a list of expressions and, if specified, a single expression.
     *
     * @param visitor Visitor
     * @param exprs List of expressions
     * @param expr Single expression, may be null
     */
    public static void apply(
            RexVisitor<@Nullable Void> visitor,
            List<? extends RexNode> exprs,
            @Nullable RexNode expr) {
        for (RexNode e : exprs) {
            e.accept(visitor);
        }
        if (expr != null) {
            expr.accept(visitor);
        }
    }

    /**
     * Flattens an expression.
     *
     * <p>Returns the same expression if it is already flat.
     */
    public static RexNode flatten(RexBuilder rexBuilder, RexNode node) {
        if (node instanceof RexCall) {
            RexCall call = (RexCall) node;
            final SqlOperator op = call.getOperator();
            final List<RexNode> flattenedOperands = flatten(call.getOperands(), op);
            if (!isFlat(call.getOperands(), op)) {
                return rexBuilder.makeCall(
                        call.getParserPosition(), call.getType(), op, flattenedOperands);
            }
        }
        return node;
    }

    /**
     * Converts a list of operands into a list that is flat with respect to the given operator. The
     * operands are assumed to be flat already.
     */
    public static List<RexNode> flatten(List<? extends RexNode> exprs, SqlOperator op) {
        if (isFlat(exprs, op)) {
            //noinspection unchecked
            return (List<RexNode>) exprs;
        }
        final List<RexNode> list = new ArrayList<>();
        flattenRecurse(list, exprs, op);
        return list;
    }

    /**
     * Returns whether a call to {@code op} with {@code exprs} as arguments would be considered
     * "flat".
     *
     * <p>For example, {@code isFlat([w, AND[x, y], z, AND)} returns false; {@code isFlat([w, x, y,
     * z], AND)} returns true.
     */
    private static boolean isFlat(List<? extends RexNode> exprs, final SqlOperator op) {
        return !isAssociative(op)
                || !exists(exprs, (Predicate1<RexNode>) expr -> isCallTo(expr, op));
    }

    /**
     * Returns false if the expression can be optimized by flattening calls to an associative
     * operator such as AND and OR.
     */
    public static boolean isFlat(RexNode expr) {
        // Use an explicit stack to avoid StackOverflowError on deeply nested
        // expressions (e.g. CALCITE-5845)
        final Deque<RexNode> stack = new ArrayDeque<>();
        stack.push(expr);
        while (!stack.isEmpty()) {
            final RexNode current = stack.pop();
            if (!(current instanceof RexCall)) {
                continue;
            }
            final RexCall call = (RexCall) current;
            if (!isFlat(call.getOperands(), call.getOperator())) {
                return false;
            }
            for (RexNode operand : call.getOperands()) {
                stack.push(operand);
            }
        }
        return true;
    }

    private static void flattenRecurse(
            List<RexNode> list, List<? extends RexNode> exprs, SqlOperator op) {
        // Use an explicit stack to avoid StackOverflowError on deeply nested
        // associative calls (e.g. CALCITE-5845)
        final Deque<RexNode> stack = new ArrayDeque<>();
        // Push in reverse order so that the leftmost operand is processed first
        for (int i = exprs.size() - 1; i >= 0; i--) {
            stack.push(exprs.get(i));
        }
        while (!stack.isEmpty()) {
            final RexNode expr = stack.pop();
            if (expr instanceof RexCall && ((RexCall) expr).getOperator() == op) {
                final List<RexNode> operands = ((RexCall) expr).getOperands();
                // Push in reverse order so that the leftmost operand is processed first
                for (int i = operands.size() - 1; i >= 0; i--) {
                    stack.push(operands.get(i));
                }
            } else {
                list.add(expr);
            }
        }
    }

    /**
     * Returns whether the input is a 'loss-less' cast, that is, a cast from which the original
     * value of the field can be certainly recovered.
     *
     * <p>For instance, int &rarr; bigint is loss-less (as you can cast back to int without loss of
     * information), but bigint &rarr; int is not loss-less.
     *
     * <p>The implementation of this method does not return false positives. However, it is not
     * complete.
     *
     * @param node input node to verify if it represents a loss-less cast
     * @return true iff the node is a loss-less cast
     */
    public static boolean isLosslessCast(RexNode node) {
        if (!node.isA(SqlKind.CAST)) {
            return false;
        }
        return isLosslessCast(((RexCall) node).getOperands().get(0).getType(), node.getType());
    }

    /**
     * Returns whether the conversion from {@code source} to {@code target} type is a 'loss-less'
     * cast, that is, a cast from which the original value of the field can be certainly recovered.
     *
     * <p>For instance, int &rarr; bigint is loss-less (as you can cast back to int without loss of
     * information), but bigint &rarr; int is not loss-less.
     *
     * <p>The implementation of this method does not return false positives. However, it is not
     * complete.
     *
     * @param source source type
     * @param target target type
     * @return 'true' when the conversion can certainly be determined to be loss-less cast, but may
     *     return 'false' for some lossless casts.
     */
    @API(since = "1.22", status = API.Status.STABLE)
    public static boolean isLosslessCast(RelDataType source, RelDataType target) {
        final SqlTypeName sourceSqlTypeName = source.getSqlTypeName();
        final SqlTypeName targetSqlTypeName = target.getSqlTypeName();

        // INT -> INT: use range containment (signed/unsigned)
        if (SqlTypeUtil.isIntType(source) && SqlTypeUtil.isIntType(target)) {
            final boolean sourceIsUnsigned =
                    SqlTypeFamily.UNSIGNED_NUMERIC.getTypeNames().contains(sourceSqlTypeName);
            final boolean targetIsUnsigned =
                    SqlTypeFamily.UNSIGNED_NUMERIC.getTypeNames().contains(targetSqlTypeName);
            if (!sourceIsUnsigned && targetIsUnsigned) {
                return false;
            }
            return SqlTypeUtil.integerRangeContains(target, source);
        }

        // CHARACTER -> CHARACTER: valid if target order >= source and length grows
        if (SqlTypeFamily.CHARACTER.getTypeNames().contains(sourceSqlTypeName)
                && SqlTypeFamily.CHARACTER.getTypeNames().contains(targetSqlTypeName)) {
            return targetSqlTypeName.compareTo(sourceSqlTypeName) >= 0
                    && source.getPrecision() <= target.getPrecision();
        }

        // NUMERIC -> CHARACTER: allow when target length accommodates sign/scale
        if (sourceSqlTypeName.getFamily() == SqlTypeFamily.NUMERIC
                && targetSqlTypeName.getFamily() == SqlTypeFamily.CHARACTER) {
            final int targetPrecision = target.getPrecision();
            if (targetPrecision == PRECISION_NOT_SPECIFIED) {
                return true;
            }
            // The precision does not bound the length of the text of an approximate
            // number, or of a DECIMAL with a negative scale:
            // CAST(6.666666666666667E0 AS VARCHAR(3)) is '6.6'
            // CAST(CAST(20000 AS DECIMAL(2, -3)) AS VARCHAR(3)) is '200'
            // The text of a DOUBLE has at most 24 characters, and that of a REAL at most 15,
            // but this value depends on the formatting performed by the runtime,
            // so we are NOT considering such casts as lossless currently.
            final int sourceScale = source.getScale();
            if (!SqlTypeUtil.isExactNumeric(source) || sourceScale < 0) {
                return false;
            }
            int sourceLength = source.getPrecision() + 1; // include sign
            if (sourceScale != 0) {
                sourceLength += sourceScale + 1; // include decimal mark
            }
            return targetPrecision >= sourceLength;
        }

        // DECIMAL -> DECIMAL: allow when precision/scale can only expand
        if (sourceSqlTypeName == SqlTypeName.DECIMAL && targetSqlTypeName == SqlTypeName.DECIMAL) {
            int sourcePrecision = source.getPrecision();
            int sourceScale = Math.max(source.getScale(), 0);
            int targetPrecision = target.getPrecision();
            int targetScale = Math.max(target.getScale(), 0);
            if (sourcePrecision <= 0 || targetPrecision <= 0) {
                return false;
            }
            return targetScale >= sourceScale
                    && (targetPrecision - targetScale) >= (sourcePrecision - sourceScale);
        }

        // INT (signed/unsigned) -> DECIMAL: valid if integer digits fit within target precision
        if (SqlTypeUtil.isIntType(source) && targetSqlTypeName == SqlTypeName.DECIMAL) {
            int targetPrecision = target.getPrecision();
            int targetScale = Math.max(target.getScale(), 0);
            int sourcePrecision = source.getPrecision();
            return sourcePrecision > 0 && (targetPrecision - targetScale) >= sourcePrecision;
        }

        // DECIMAL -> INT: only when scale = 0 and range fits target integer type
        if (sourceSqlTypeName == SqlTypeName.DECIMAL && SqlTypeUtil.isIntType(target)) {
            if (source.getScale() != 0) {
                return false;
            }
            return SqlTypeUtil.integerRangeContains(target, source);
        }

        // APPROXIMATE NUMERIC -> APPROXIMATE NUMERIC: allow when target precision >= source
        // precision
        if (SqlTypeFamily.APPROXIMATE_NUMERIC.getTypeNames().contains(sourceSqlTypeName)
                && SqlTypeFamily.APPROXIMATE_NUMERIC.getTypeNames().contains(targetSqlTypeName)) {
            // Lossless if target has at least as many significant digits as source
            final int sourcePrecision = source.getPrecision();
            final int targetPrecision = target.getPrecision();
            return targetPrecision >= sourcePrecision;
        }

        // EXACT NUMERIC -> APPROXIMATE NUMERIC: allow only for scale=0 values within target digits
        if (SqlTypeFamily.EXACT_NUMERIC.getTypeNames().contains(sourceSqlTypeName)
                && SqlTypeFamily.APPROXIMATE_NUMERIC.getTypeNames().contains(targetSqlTypeName)) {
            final int targetPrecision = target.getPrecision();

            // DECIMAL -> APPROXIMATE NUMERIC
            if (sourceSqlTypeName == SqlTypeName.DECIMAL) {
                final int sourcePrecision = source.getPrecision();
                if (sourcePrecision <= 0 || source.getScale() != 0) {
                    return false;
                }
                // scale is 0, just check precision
                return sourcePrecision <= targetPrecision;
            }

            // INT (signed/unsigned) -> APPROXIMATE NUMERIC
            int sourcePrecision = source.getPrecision();
            return sourcePrecision > 0 && sourcePrecision <= targetPrecision;
        }

        return false;
    }

    /**
     * Converts an expression to conjunctive normal form (CNF).
     *
     * <p>The following expression is in CNF:
     *
     * <blockquote>
     *
     * (a OR b) AND (c OR d)
     *
     * </blockquote>
     *
     * <p>The following expression is not in CNF:
     *
     * <blockquote>
     *
     * (a AND b) OR c
     *
     * </blockquote>
     *
     * <p>but can be converted to CNF:
     *
     * <blockquote>
     *
     * (a OR c) AND (b OR c)
     *
     * </blockquote>
     *
     * <p>The following expression is not in CNF:
     *
     * <blockquote>
     *
     * NOT (a OR NOT b)
     *
     * </blockquote>
     *
     * <p>but can be converted to CNF by applying de Morgan's theorem:
     *
     * <blockquote>
     *
     * NOT a AND b
     *
     * </blockquote>
     *
     * <p>Expressions not involving AND, OR or NOT at the top level are in CNF.
     */
    public static RexNode toCnf(RexBuilder rexBuilder, RexNode rex) {
        return new CnfHelper(rexBuilder, -1).toCnf(rex);
    }

    /**
     * Similar to {@link #toCnf(RexBuilder, RexNode)}; however, it lets you specify a threshold in
     * the number of nodes that can be created out of the conversion.
     *
     * <p>If the number of resulting nodes exceeds that threshold, stops conversion and returns the
     * original expression.
     *
     * <p>If the threshold is negative it is ignored.
     *
     * <p>Leaf nodes in the expression do not count towards the threshold.
     */
    public static RexNode toCnf(RexBuilder rexBuilder, int maxCnfNodeCount, RexNode rex) {
        return new CnfHelper(rexBuilder, maxCnfNodeCount).toCnf(rex);
    }

    /**
     * Converts an expression to disjunctive normal form (DNF).
     *
     * <p>DNF: It is a form of logical formula which is disjunction of conjunctive clauses.
     *
     * <p>All logical formulas can be converted into DNF.
     *
     * <p>The following expression is in DNF:
     *
     * <blockquote>
     *
     * (a AND b) OR (c AND d)
     *
     * </blockquote>
     *
     * <p>The following expression is not in CNF:
     *
     * <blockquote>
     *
     * (a OR b) AND c
     *
     * </blockquote>
     *
     * <p>but can be converted to DNF:
     *
     * <blockquote>
     *
     * (a AND c) OR (b AND c)
     *
     * </blockquote>
     *
     * <p>The following expression is not in CNF:
     *
     * <blockquote>
     *
     * NOT (a OR NOT b)
     *
     * </blockquote>
     *
     * <p>but can be converted to DNF by applying de Morgan's theorem:
     *
     * <blockquote>
     *
     * NOT a AND b
     *
     * </blockquote>
     *
     * <p>Expressions not involving AND, OR or NOT at the top level are in DNF.
     */
    public static RexNode toDnf(RexBuilder rexBuilder, RexNode rex) {
        return new DnfHelper(rexBuilder).toDnf(rex);
    }

    /**
     * Returns whether an operator is associative. AND is associative, which means that "(x AND y)
     * and z" is equivalent to "x AND (y AND z)". We might well flatten the tree, and write "AND(x,
     * y, z)".
     */
    private static boolean isAssociative(SqlOperator op) {
        return op.getKind() == SqlKind.AND || op.getKind() == SqlKind.OR;
    }

    /** Returns whether there is an element in {@code list} for which {@code predicate} is true. */
    public static <E> boolean exists(List<? extends E> list, Predicate1<E> predicate) {
        for (E e : list) {
            if (predicate.apply(e)) {
                return true;
            }
        }
        return false;
    }

    /** Returns whether {@code predicate} is true for all elements of {@code list}. */
    public static <E> boolean all(List<? extends E> list, Predicate1<E> predicate) {
        for (E e : list) {
            if (!predicate.apply(e)) {
                return false;
            }
        }
        return true;
    }

    /** Shifts every {@link RexInputRef} in an expression by {@code offset}. */
    public static RexNode shift(RexNode node, final int offset) {
        if (offset == 0) {
            return node;
        }
        return node.accept(new RexShiftShuttle(offset));
    }

    /** Shifts every {@link RexInputRef} in an expression by {@code offset}. */
    public static List<RexNode> shift(Iterable<RexNode> nodes, int offset) {
        return new RexShiftShuttle(offset).visitList(nodes);
    }

    /**
     * Shifts every {@link RexInputRef} in an expression higher than {@code start} by {@code
     * offset}.
     */
    public static RexNode shift(RexNode node, final int start, final int offset) {
        return node.accept(
                new RexShuttle() {
                    @Override
                    public RexNode visitInputRef(RexInputRef input) {
                        final int index = input.getIndex();
                        if (index < start) {
                            return input;
                        }
                        return new RexInputRef(index + offset, input.getType());
                    }
                });
    }

    /**
     * Shifts every {@link RexFieldAccess} with {@link CorrelationId} in an {@link RelNode} by
     * {@code offset}.
     */
    public static RelNode shiftFieldAccess(
            RexBuilder rexBuilder,
            RelNode node,
            final CorrelationId id,
            RelNode outer,
            final int offset) {
        if (offset == 0) {
            return node;
        }

        RexNode correl = rexBuilder.makeCorrel(outer.getRowType(), id);
        return node.accept(
                new RexShuttle() {
                    @Override
                    public RexNode visitFieldAccess(RexFieldAccess fieldAccess) {
                        if (fieldAccess.getReferenceExpr() instanceof RexCorrelVariable
                                && ((RexCorrelVariable) fieldAccess.getReferenceExpr())
                                        .id.equals(id)) {
                            return rexBuilder.makeFieldAccess(
                                    correl, fieldAccess.getField().getIndex() + offset);
                        }
                        return fieldAccess;
                    }
                });
    }

    /**
     * Creates an equivalent version of a node where common factors among ORs are pulled up.
     *
     * <p>For example,
     *
     * <blockquote>
     *
     * (a AND b) OR (a AND c AND d)
     *
     * </blockquote>
     *
     * <p>becomes
     *
     * <blockquote>
     *
     * a AND (b OR (c AND d))
     *
     * </blockquote>
     *
     * <p>Note that this result is not in CNF (see {@link #toCnf(RexBuilder, RexNode)}) because
     * there is an AND inside an OR.
     *
     * <p>This form is useful if, say, {@code a} contains columns from only the left-hand side of a
     * join, and can be pushed to the left input.
     *
     * @param rexBuilder Rex builder
     * @param node Expression to transform
     * @return Equivalent expression with common factors pulled up
     */
    public static RexNode pullFactors(RexBuilder rexBuilder, RexNode node) {
        return new CnfHelper(rexBuilder, -1).pull(node);
    }

    @Deprecated // to be removed before 2.0
    public static List<RexNode> fixUp(
            final RexBuilder rexBuilder, List<RexNode> nodes, final RelDataType rowType) {
        final List<RelDataType> typeList = RelOptUtil.getFieldTypeList(rowType);
        return fixUp(rexBuilder, nodes, typeList);
    }

    /**
     * Fixes up the type of all {@link RexInputRef}s in an expression to match differences in
     * nullability.
     *
     * <p>Such differences in nullability occur when expressions are moved through outer joins.
     *
     * <p>Throws if there any greater inconsistencies of type.
     */
    public static List<RexNode> fixUp(
            final RexBuilder rexBuilder, List<RexNode> nodes, final List<RelDataType> fieldTypes) {
        return new FixNullabilityShuttle(rexBuilder, fieldTypes).apply(nodes);
    }

    /** Transforms a list of expressions into a list of their types. */
    public static List<RelDataType> types(List<? extends RexNode> nodes) {
        return Util.transform(nodes, RexNode::getType);
    }

    public static List<RelDataTypeFamily> families(List<RelDataType> types) {
        return Util.transform(types, RelDataType::getFamily);
    }

    /**
     * Removes all expressions from a list that are equivalent to a given expression. Returns
     * whether any were removed.
     */
    public static boolean removeAll(List<RexNode> targets, RexNode e) {
        int count = 0;
        Iterator<RexNode> iterator = targets.iterator();
        while (iterator.hasNext()) {
            RexNode next = iterator.next();
            if (next.equals(e)) {
                ++count;
                iterator.remove();
            }
        }
        return count > 0;
    }

    /**
     * Returns whether two {@link RexNode}s are structurally equal.
     *
     * <p>This method considers structure, not semantics. 'x &lt; y' is not equivalent to 'y &gt;
     * x'.
     */
    @Deprecated // use e1.equals(e2)
    public static boolean eq(RexNode e1, RexNode e2) {
        return e1 == e2 || e1.toString().equals(e2.toString());
    }

    /**
     * Simplifies a boolean expression, always preserving its type and its nullability.
     *
     * <p>This is useful if you are simplifying expressions in a {@link Project}.
     *
     * @deprecated Use {@link RexSimplify#simplifyPreservingType(RexNode)}, which allows you to
     *     specify an {@link RexExecutor}.
     */
    @Deprecated // to be removed before 2.0
    public static RexNode simplifyPreservingType(RexBuilder rexBuilder, RexNode e) {
        return new RexSimplify(rexBuilder, RelOptPredicateList.EMPTY, EXECUTOR)
                .simplifyPreservingType(e);
    }

    /**
     * Simplifies a boolean expression, leaving UNKNOWN values as UNKNOWN, and using the default
     * executor.
     *
     * @deprecated Create a {@link RexSimplify}, then call its {@link RexSimplify#simplify(RexNode,
     *     RexUnknownAs)} method.
     */
    @Deprecated // to be removed before 2.0
    public static RexNode simplify(RexBuilder rexBuilder, RexNode e) {
        return new RexSimplify(rexBuilder, RelOptPredicateList.EMPTY, EXECUTOR).simplify(e);
    }

    /**
     * Simplifies a boolean expression, using the default executor.
     *
     * <p>In particular:
     *
     * <ul>
     *   <li>{@code simplify(x = 1 AND y = 2 AND NOT x = 1)} returns {@code y = 2}
     *   <li>{@code simplify(x = 1 AND FALSE)} returns {@code FALSE}
     * </ul>
     *
     * <p>If the expression is a predicate in a WHERE clause, UNKNOWN values have the same effect as
     * FALSE. In situations like this, specify {@code unknownAsFalse = true}, so and we can switch
     * from 3-valued logic to simpler 2-valued logic and make more optimizations.
     *
     * @param rexBuilder Rex builder
     * @param e Expression to simplify
     * @param unknownAsFalse Whether to convert UNKNOWN values to FALSE
     * @deprecated Create a {@link RexSimplify}, then call its {@link RexSimplify#simplify(RexNode,
     *     RexUnknownAs)} method.
     */
    @Deprecated // to be removed before 2.0
    public static RexNode simplify(RexBuilder rexBuilder, RexNode e, boolean unknownAsFalse) {
        return new RexSimplify(rexBuilder, RelOptPredicateList.EMPTY, EXECUTOR)
                .simplifyUnknownAs(e, RexUnknownAs.falseIf(unknownAsFalse));
    }

    /**
     * Simplifies a conjunction of boolean expressions.
     *
     * @deprecated Use {@link RexSimplify#simplifyAnds(Iterable, RexUnknownAs)}.
     */
    @Deprecated // to be removed before 2.0
    public static RexNode simplifyAnds(RexBuilder rexBuilder, Iterable<? extends RexNode> nodes) {
        return new RexSimplify(rexBuilder, RelOptPredicateList.EMPTY, EXECUTOR)
                .simplifyAnds(nodes, RexUnknownAs.UNKNOWN);
    }

    @Deprecated // to be removed before 2.0
    public static RexNode simplifyAnds(
            RexBuilder rexBuilder, Iterable<? extends RexNode> nodes, boolean unknownAsFalse) {
        return new RexSimplify(rexBuilder, RelOptPredicateList.EMPTY, EXECUTOR)
                .simplifyAnds(nodes, RexUnknownAs.falseIf(unknownAsFalse));
    }

    /** Negates a logical expression by adding or removing a NOT. */
    public static RexNode not(RexNode e) {
        switch (e.getKind()) {
            case NOT:
                return ((RexCall) e).getOperands().get(0);
            default:
                return addNot(e);
        }
    }

    private static RexNode addNot(RexNode e) {
        return new RexCall(e.getType(), SqlStdOperatorTable.NOT, ImmutableList.of(e));
    }

    @API(since = "1.27.0", status = API.Status.EXPERIMENTAL)
    public static SqlOperator op(SqlKind kind) {
        switch (kind) {
            case IS_FALSE:
                return SqlStdOperatorTable.IS_FALSE;
            case IS_TRUE:
                return SqlStdOperatorTable.IS_TRUE;
            case IS_UNKNOWN:
                return SqlStdOperatorTable.IS_UNKNOWN;
            case IS_NULL:
                return SqlStdOperatorTable.IS_NULL;
            case IS_NOT_FALSE:
                return SqlStdOperatorTable.IS_NOT_FALSE;
            case IS_NOT_TRUE:
                return SqlStdOperatorTable.IS_NOT_TRUE;
            case IS_NOT_NULL:
                return SqlStdOperatorTable.IS_NOT_NULL;
            case IS_DISTINCT_FROM:
                return SqlStdOperatorTable.IS_DISTINCT_FROM;
            case IS_NOT_DISTINCT_FROM:
                return SqlStdOperatorTable.IS_NOT_DISTINCT_FROM;
            case EQUALS:
                return SqlStdOperatorTable.EQUALS;
            case NOT_EQUALS:
                return SqlStdOperatorTable.NOT_EQUALS;
            case LESS_THAN:
                return SqlStdOperatorTable.LESS_THAN;
            case GREATER_THAN:
                return SqlStdOperatorTable.GREATER_THAN;
            case LESS_THAN_OR_EQUAL:
                return SqlStdOperatorTable.LESS_THAN_OR_EQUAL;
            case GREATER_THAN_OR_EQUAL:
                return SqlStdOperatorTable.GREATER_THAN_OR_EQUAL;
            case AND:
                return SqlStdOperatorTable.AND;
            case OR:
                return SqlStdOperatorTable.OR;
            case COALESCE:
                return SqlStdOperatorTable.COALESCE;
            default:
                throw new AssertionError(kind);
        }
    }

    @Deprecated // to be removed before 2.0
    public static RexNode simplifyAnd(RexBuilder rexBuilder, RexCall e, boolean unknownAsFalse) {
        return new RexSimplify(rexBuilder, RelOptPredicateList.EMPTY, EXECUTOR)
                .simplifyAnd(e, RexUnknownAs.falseIf(unknownAsFalse));
    }

    @Deprecated // to be removed before 2.0
    public static RexNode simplifyAnd2(
            RexBuilder rexBuilder, List<RexNode> terms, List<RexNode> notTerms) {
        return new RexSimplify(rexBuilder, RelOptPredicateList.EMPTY, EXECUTOR)
                .simplifyAnd2(terms, notTerms);
    }

    @Deprecated // to be removed before 2.0
    public static RexNode simplifyAnd2ForUnknownAsFalse(
            RexBuilder rexBuilder, List<RexNode> terms, List<RexNode> notTerms) {
        return new RexSimplify(rexBuilder, RelOptPredicateList.EMPTY, EXECUTOR)
                .simplifyAnd2ForUnknownAsFalse(terms, notTerms);
    }

    public static @Nullable RexNode negate(RexBuilder rexBuilder, RexCall call) {
        switch (call.getKind()) {
            case EQUALS:
            case NOT_EQUALS:
            case LESS_THAN:
            case GREATER_THAN:
            case LESS_THAN_OR_EQUAL:
            case GREATER_THAN_OR_EQUAL:
                final SqlOperator op = op(call.getKind().negateNullSafe());
                return rexBuilder.makeCall(call.getParserPosition(), op, call.getOperands());
            default:
                break;
        }
        return null;
    }

    public static @Nullable RexNode invert(RexBuilder rexBuilder, RexCall call) {
        switch (call.getKind()) {
            case EQUALS:
            case NOT_EQUALS:
            case LESS_THAN:
            case GREATER_THAN:
            case LESS_THAN_OR_EQUAL:
            case GREATER_THAN_OR_EQUAL:
                final SqlOperator op = requireNonNull(call.getOperator().reverse());
                return rexBuilder.makeCall(
                        call.getParserPosition(), op, Lists.reverse(call.getOperands()));
            default:
                return null;
        }
    }

    @Deprecated // to be removed before 2.0
    public static RexNode simplifyOr(RexBuilder rexBuilder, RexCall call) {
        return new RexSimplify(rexBuilder, RelOptPredicateList.EMPTY, EXECUTOR)
                .simplifyUnknownAs(call, RexUnknownAs.UNKNOWN);
    }

    @Deprecated // to be removed before 2.0
    public static RexNode simplifyOrs(RexBuilder rexBuilder, List<RexNode> terms) {
        return new RexSimplify(rexBuilder, RelOptPredicateList.EMPTY, EXECUTOR)
                .simplifyUnknownAs(
                        RexUtil.composeDisjunction(rexBuilder, terms), RexUnknownAs.UNKNOWN);
    }

    /** Creates the expression {@code e1 AND NOT notTerm1 AND NOT notTerm2 ...}. */
    public static RexNode andNot(RexBuilder rexBuilder, RexNode e, RexNode... notTerms) {
        return andNot(rexBuilder, e, Arrays.asList(notTerms));
    }

    /**
     * Creates the expression {@code e1 AND NOT notTerm1 AND NOT notTerm2 ...}.
     *
     * <p>Examples:
     *
     * <ul>
     *   <li>andNot(p) returns "p"
     *   <li>andNot(p, n1, n2) returns "p AND NOT n1 AND NOT n2"
     *   <li>andNot(x = 10, x = 20, y = 30, x = 30) returns "x = 10 AND NOT (y = 30)"
     * </ul>
     */
    public static RexNode andNot(
            final RexBuilder rexBuilder, RexNode e, Iterable<? extends RexNode> notTerms) {
        // If "e" is of the form "x = literal", remove all "x = otherLiteral"
        // terms from notTerms.
        switch (e.getKind()) {
            case EQUALS:
                final RexCall call = (RexCall) e;
                if (call.getOperands().get(1) instanceof RexLiteral) {
                    notTerms =
                            Util.filter(
                                    notTerms,
                                    e2 -> {
                                        switch (e2.getKind()) {
                                            case EQUALS:
                                                RexCall call2 = (RexCall) e2;
                                                if (call2.getOperands()
                                                                .get(0)
                                                                .equals(call.getOperands().get(0))
                                                        && call2.getOperands().get(1)
                                                                instanceof RexLiteral
                                                        && !call.getOperands()
                                                                .get(1)
                                                                .equals(
                                                                        call2.getOperands()
                                                                                .get(1))) {
                                                    return false;
                                                }
                                                break;
                                            default:
                                                break;
                                        }
                                        return true;
                                    });
                }
                break;
            default:
                break;
        }
        return composeConjunction(
                rexBuilder,
                Iterables.concat(
                        ImmutableList.of(e), Util.transform(notTerms, e2 -> not(rexBuilder, e2))));
    }

    /**
     * Returns whether a given operand of a CASE expression is a predicate.
     *
     * <p>A switched case (CASE x WHEN x1 THEN v1 ... ELSE e END) has an even number of arguments
     * and odd-numbered arguments are predicates.
     *
     * <p>A condition case (CASE WHEN p1 THEN v1 ... ELSE e END) has an odd number of arguments and
     * even-numbered arguments are predicates, except for the last argument.
     */
    public static boolean isCasePredicate(RexCall call, int i) {
        assert call.getKind() == SqlKind.CASE;
        return i < call.operands.size() - 1 && (call.operands.size() - i) % 2 == 1;
    }

    private static boolean containsFalse(Iterable<RexNode> nodes) {
        for (RexNode node : nodes) {
            if (node.isAlwaysFalse()) {
                return true;
            }
        }
        return false;
    }

    private static boolean containsTrue(Iterable<RexNode> nodes) {
        for (RexNode node : nodes) {
            if (node.isAlwaysTrue()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns a function that applies NOT to its argument.
     *
     * @deprecated Use {@link #not}
     */
    @SuppressWarnings("Guava")
    @Deprecated // to be removed before 2.0
    public static com.google.common.base.Function<RexNode, RexNode> notFn(
            final RexBuilder rexBuilder) {
        return e -> not(rexBuilder, e);
    }

    /**
     * If the RexNode contains position information, return it. Otherwise, return SqlParserPos.ZERO.
     */
    public static SqlParserPos getPos(RexNode e) {
        if (e instanceof RexCall) {
            return ((RexCall) e).getParserPosition();
        }
        return SqlParserPos.ZERO;
    }

    /**
     * Applies NOT to an expression.
     *
     * <p>Unlike {@link #not}, may strengthen the type from {@code BOOLEAN} to {@code BOOLEAN NOT
     * NULL}.
     */
    static RexNode not(final RexBuilder rexBuilder, RexNode input) {
        return input.isAlwaysTrue()
                ? rexBuilder.makeLiteral(false)
                : input.isAlwaysFalse()
                        ? rexBuilder.makeLiteral(true)
                        : input.getKind() == SqlKind.NOT
                                ? ((RexCall) input).operands.get(0)
                                : rexBuilder.makeCall(
                                        getPos(input), SqlStdOperatorTable.NOT, input);
    }

    /** Returns whether an expression contains a {@link RexCorrelVariable}. */
    public static boolean containsCorrelation(RexNode condition) {
        try {
            condition.accept(CorrelationFinder.INSTANCE);
            return false;
        } catch (Util.FoundOne e) {
            return true;
        }
    }

    /**
     * Returns whether an expression references a {@link RexCorrelVariable} whose id is in {@code
     * ids}, either directly (typically through a {@link RexFieldAccess}) or transitively via the
     * inner plan of a {@link RexSubQuery}.
     */
    public static boolean containsCorrelation(RexNode condition, Set<CorrelationId> ids) {
        if (ids.isEmpty()) {
            return false;
        }
        try {
            condition.accept(new CorrelationFinder(ids));
            return false;
        } catch (Util.FoundOne e) {
            return true;
        }
    }

    /**
     * Given an expression, it will swap the table references contained in its {@link
     * RexTableInputRef} using the contents in the map.
     */
    public static RexNode swapTableReferences(
            final RexBuilder rexBuilder,
            final RexNode node,
            final Map<RelTableRef, RelTableRef> tableMapping) {
        return swapTableColumnReferences(rexBuilder, node, tableMapping, null);
    }

    /**
     * Given an expression, it will swap its column references {@link RexTableInputRef} using the
     * contents in the map (in particular, the first element of the set in the map value).
     */
    public static RexNode swapColumnReferences(
            final RexBuilder rexBuilder,
            final RexNode node,
            final Map<RexTableInputRef, Set<RexTableInputRef>> ec) {
        return swapTableColumnReferences(rexBuilder, node, null, ec);
    }

    /**
     * Given an expression, it will swap the table references contained in its {@link
     * RexTableInputRef} using the contents in the first map, and then it will swap the column
     * references {@link RexTableInputRef} using the contents in the second map (in particular, the
     * first element of the set in the map value).
     */
    public static RexNode swapTableColumnReferences(
            final RexBuilder rexBuilder,
            final RexNode node,
            final @Nullable Map<RelTableRef, RelTableRef> tableMapping,
            final @Nullable Map<RexTableInputRef, Set<RexTableInputRef>> ec) {
        RexShuttle visitor =
                new RexShuttle() {
                    @Override
                    public RexNode visitTableInputRef(RexTableInputRef inputRef) {
                        if (tableMapping != null) {
                            RexTableInputRef inputRefFinal = inputRef;
                            inputRef =
                                    RexTableInputRef.of(
                                            requireNonNull(
                                                    tableMapping.get(inputRef.getTableRef()),
                                                    () ->
                                                            "tableMapping.get(...) for "
                                                                    + inputRefFinal.getTableRef()),
                                            inputRef.getIndex(),
                                            inputRef.getType());
                        }
                        if (ec != null) {
                            Set<RexTableInputRef> s = ec.get(inputRef);
                            if (s != null) {
                                inputRef = s.iterator().next();
                            }
                        }
                        return inputRef;
                    }
                };
        return visitor.apply(node);
    }

    /**
     * Given an expression, it will swap the column references {@link RexTableInputRef} using the
     * contents in the first map (in particular, the first element of the set in the map value), and
     * then it will swap the table references contained in its {@link RexTableInputRef} using the
     * contents in the second map.
     */
    public static RexNode swapColumnTableReferences(
            final RexBuilder rexBuilder,
            final RexNode node,
            final Map<RexTableInputRef, ? extends @Nullable Set<RexTableInputRef>> ec,
            final @Nullable Map<RelTableRef, RelTableRef> tableMapping) {
        RexShuttle visitor =
                new RexShuttle() {
                    @Override
                    public RexNode visitTableInputRef(RexTableInputRef inputRef) {
                        if (ec != null) {
                            Set<RexTableInputRef> s = ec.get(inputRef);
                            if (s != null) {
                                inputRef = s.iterator().next();
                            }
                        }
                        if (tableMapping != null) {
                            RexTableInputRef inputRefFinal = inputRef;
                            inputRef =
                                    RexTableInputRef.of(
                                            requireNonNull(
                                                    tableMapping.get(inputRef.getTableRef()),
                                                    () ->
                                                            "tableMapping.get(...) for "
                                                                    + inputRefFinal.getTableRef()),
                                            inputRef.getIndex(),
                                            inputRef.getType());
                        }
                        return inputRef;
                    }
                };
        return visitor.apply(node);
    }

    /**
     * Gather all table references in input expressions.
     *
     * @param nodes expressions
     * @return set of table references
     */
    public static Set<RelTableRef> gatherTableReferences(final List<RexNode> nodes) {
        final Set<RelTableRef> occurrences = new HashSet<>();
        new RexVisitorImpl<@Nullable Void>(true) {
            @Override
            public Void visitTableInputRef(RexTableInputRef ref) {
                occurrences.add(ref.getTableRef());
                return super.visitTableInputRef(ref);
            }
        }.visitEach(nodes);
        return occurrences;
    }

    /** Given some expressions, gets the indices of the non-constant ones. */
    public static ImmutableBitSet getNonConstColumns(List<RexNode> expressions) {
        ImmutableBitSet cols = ImmutableBitSet.range(0, expressions.size());
        return getNonConstColumns(cols, expressions);
    }

    /** Given some expressions and columns, gets the indices of the non-constant ones. */
    public static ImmutableBitSet getNonConstColumns(
            ImmutableBitSet columns, List<RexNode> expressions) {
        ImmutableBitSet.Builder nonConstCols = ImmutableBitSet.builder();
        for (int col : columns) {
            if (!isLiteral(expressions.get(col), true)) {
                nonConstCols.set(col);
            }
        }
        return nonConstCols.build();
    }

    // ~ Inner Classes ----------------------------------------------------------

    /** Walks over expressions and builds a bank of common sub-expressions. */
    private static class ExpressionNormalizer extends RexVisitorImpl<@Nullable RexNode> {
        final Map<RexNode, RexNode> map = new HashMap<>();
        final boolean allowDups;

        protected ExpressionNormalizer(boolean allowDups) {
            super(true);
            this.allowDups = allowDups;
        }

        protected RexNode register(RexNode expr) {
            final RexNode previous = map.put(expr, expr);
            if (!allowDups && (previous != null)) {
                throw new SubExprExistsException(expr);
            }
            return expr;
        }

        protected RexNode lookup(RexNode expr) {
            return requireNonNull(
                    map.get(expr), () -> "missing normalization for expression " + expr);
        }

        @Override
        public RexNode visitInputRef(RexInputRef inputRef) {
            return register(inputRef);
        }

        @Override
        public RexNode visitLiteral(RexLiteral literal) {
            return register(literal);
        }

        @Override
        public RexNode visitCorrelVariable(RexCorrelVariable correlVariable) {
            return register(correlVariable);
        }

        @Override
        public RexNode visitCall(RexCall call) {
            List<RexNode> normalizedOperands = new ArrayList<>();
            int diffCount = 0;
            for (RexNode operand : call.getOperands()) {
                operand.accept(this);
                final RexNode normalizedOperand = lookup(operand);
                normalizedOperands.add(normalizedOperand);
                if (normalizedOperand != operand) {
                    ++diffCount;
                }
            }
            if (diffCount > 0) {
                call = call.clone(call.getType(), normalizedOperands);
            }
            return register(call);
        }

        @Override
        public RexNode visitDynamicParam(RexDynamicParam dynamicParam) {
            return register(dynamicParam);
        }

        @Override
        public RexNode visitRangeRef(RexRangeRef rangeRef) {
            return register(rangeRef);
        }

        @Override
        public RexNode visitFieldAccess(RexFieldAccess fieldAccess) {
            final RexNode expr = fieldAccess.getReferenceExpr();
            expr.accept(this);
            final RexNode normalizedExpr = lookup(expr);
            if (normalizedExpr != expr) {
                fieldAccess =
                        new RexFieldAccess(
                                normalizedExpr, fieldAccess.getField(), fieldAccess.getType());
            }
            return register(fieldAccess);
        }

        /** Thrown if there is a sub-expression. */
        private static class SubExprExistsException extends ControlFlowException {
            SubExprExistsException(RexNode expr) {
                Util.discard(expr);
            }
        }
    }

    /**
     * Walks over an expression and throws an exception if it finds an {@link RexInputRef} with an
     * ordinal beyond the number of fields in the input row type, or a {@link RexLocalRef} with
     * ordinal greater than that set using {@link #setLimit(int)}.
     */
    private static class ForwardRefFinder extends RexVisitorImpl<@Nullable Void> {
        private int limit = -1;
        private final RelDataType inputRowType;

        ForwardRefFinder(RelDataType inputRowType) {
            super(true);
            this.inputRowType = inputRowType;
        }

        @Override
        public Void visitInputRef(RexInputRef inputRef) {
            super.visitInputRef(inputRef);
            if (inputRef.getIndex() >= inputRowType.getFieldCount()) {
                throw new IllegalForwardRefException();
            }
            return null;
        }

        @Override
        public Void visitLocalRef(RexLocalRef inputRef) {
            super.visitLocalRef(inputRef);
            if (inputRef.getIndex() >= limit) {
                throw new IllegalForwardRefException();
            }
            return null;
        }

        public void setLimit(int limit) {
            this.limit = limit;
        }

        /**
         * Thrown to abort a visit when we find an illegal forward reference. It changes control
         * flow but is not considered an error.
         */
        static class IllegalForwardRefException extends ControlFlowException {}
    }

    /** Visitor which builds a bitmap of the inputs used by an expression. */
    public static class FieldAccessFinder extends RexVisitorImpl<@Nullable Void> {
        private final List<RexFieldAccess> fieldAccessList;

        public FieldAccessFinder() {
            super(true);
            fieldAccessList = new ArrayList<>();
        }

        @Override
        public Void visitFieldAccess(RexFieldAccess fieldAccess) {
            fieldAccessList.add(fieldAccess);
            return null;
        }

        @Override
        public Void visitCall(RexCall call) {
            visitEach(call.operands);
            return null;
        }

        public List<RexFieldAccess> getFieldAccessList() {
            return fieldAccessList;
        }
    }

    /** Helps {@link org.apache.calcite.rex.RexUtil#toCnf}. */
    private static class CnfHelper {
        final RexBuilder rexBuilder;
        int currentCount;
        final int maxNodeCount; // negative means no limit

        private CnfHelper(RexBuilder rexBuilder, int maxNodeCount) {
            this.rexBuilder = rexBuilder;
            this.maxNodeCount = maxNodeCount;
        }

        public RexNode toCnf(RexNode rex) {
            try {
                this.currentCount = 0;
                return toCnf2(rex);
            } catch (PlanTooComplexError e) {
                Util.swallow(e, null);
                return rex;
            }
        }

        private RexNode toCnf2(RexNode rex) {
            final List<RexNode> operands;
            switch (rex.getKind()) {
                case AND:
                    incrementAndCheck();
                    operands = flattenAnd(((RexCall) rex).getOperands());
                    final List<RexNode> cnfOperands = new ArrayList<>();
                    for (RexNode node : operands) {
                        RexNode cnf = toCnf2(node);
                        switch (cnf.getKind()) {
                            case AND:
                                incrementAndCheck();
                                cnfOperands.addAll(((RexCall) cnf).getOperands());
                                break;
                            default:
                                incrementAndCheck();
                                cnfOperands.add(cnf);
                        }
                    }
                    return and(cnfOperands);
                case OR:
                    incrementAndCheck();
                    operands = flattenOr(((RexCall) rex).getOperands());
                    final RexNode head = operands.get(0);
                    final RexNode headCnf = toCnf2(head);
                    final List<RexNode> headCnfs = RelOptUtil.conjunctions(headCnf);
                    final RexNode tail = or(Util.skip(operands));
                    final RexNode tailCnf = toCnf2(tail);
                    final List<RexNode> tailCnfs = RelOptUtil.conjunctions(tailCnf);
                    final List<RexNode> list = new ArrayList<>();
                    for (RexNode h : headCnfs) {
                        for (RexNode t : tailCnfs) {
                            list.add(or(ImmutableList.of(h, t)));
                        }
                    }
                    return and(list);
                case NOT:
                    final RexNode arg = ((RexCall) rex).getOperands().get(0);
                    switch (arg.getKind()) {
                        case NOT:
                            return toCnf2(((RexCall) arg).getOperands().get(0));
                        case OR:
                            operands = ((RexCall) arg).getOperands();
                            return toCnf2(
                                    and(Util.transform(flattenOr(operands), RexUtil::addNot)));
                        case AND:
                            operands = ((RexCall) arg).getOperands();
                            return toCnf2(
                                    or(Util.transform(flattenAnd(operands), RexUtil::addNot)));
                        default:
                            incrementAndCheck();
                            return rex;
                    }
                default:
                    incrementAndCheck();
                    return rex;
            }
        }

        private void incrementAndCheck() {
            if (maxNodeCount >= 0 && ++currentCount > maxNodeCount) {
                throw new PlanTooComplexError();
            }
        }

        private RexNode pull(RexNode rex) {
            final List<RexNode> operands;
            switch (rex.getKind()) {
                case AND:
                    operands = flattenAnd(((RexCall) rex).getOperands());
                    return and(pullList(operands));
                case OR:
                    operands = flattenOr(((RexCall) rex).getOperands());
                    final Map<RexNode, RexNode> factors = commonFactors(operands);
                    if (factors.isEmpty()) {
                        return or(operands);
                    }
                    final List<RexNode> list = new ArrayList<>();
                    for (RexNode operand : operands) {
                        list.add(removeFactor(factors, operand));
                    }
                    return and(Iterables.concat(factors.values(), ImmutableList.of(or(list))));
                default:
                    return rex;
            }
        }

        private List<RexNode> pullList(List<RexNode> nodes) {
            final List<RexNode> list = new ArrayList<>();
            for (RexNode node : nodes) {
                RexNode pulled = pull(node);
                switch (pulled.getKind()) {
                    case AND:
                        list.addAll(((RexCall) pulled).getOperands());
                        break;
                    default:
                        list.add(pulled);
                }
            }
            return list;
        }

        private LinkedHashMap<RexNode, RexNode> commonFactors(List<RexNode> nodes) {
            // make sure the result is in deterministic order
            final LinkedHashMap<RexNode, RexNode> map = new LinkedHashMap<>();
            int i = 0;
            for (RexNode node : nodes) {
                if (i++ == 0) {
                    for (RexNode conjunction : RelOptUtil.conjunctions(node)) {
                        RexNode normalized = normalizeComparison(conjunction);
                        map.put(normalized, conjunction);
                    }
                } else {
                    map.keySet()
                            .retainAll(
                                    Util.transform(
                                            RelOptUtil.conjunctions(node),
                                            this::normalizeComparison));
                }
            }
            return map;
        }

        private RexNode removeFactor(Map<RexNode, RexNode> factors, RexNode node) {
            List<RexNode> list = new ArrayList<>();
            for (RexNode operand : RelOptUtil.conjunctions(node)) {
                RexNode normalized = normalizeComparison(operand);
                if (!factors.containsKey(normalized)) {
                    list.add(operand);
                }
            }
            return and(list);
        }

        /**
         * Normalizes a comparison expression so that, when possible, an input ref appears on the
         * left and a literal or higher-index input ref appears on the right. This exploits the
         * symmetry of comparisons to help {@link #commonFactors} recognize equivalent terms.
         *
         * <p>Only comparisons that involve an input ref are normalized: if both operands are input
         * refs, the lower-index one is placed on the left; if exactly one operand is an input ref,
         * it is placed on the left. Comparisons whose operands are not input refs (for example, two
         * CASTs) are returned unchanged.
         */
        private RexNode normalizeComparison(RexNode rex) {
            if (rex instanceof RexCall) {
                RexCall call = (RexCall) rex;
                switch (call.getKind()) {
                    case EQUALS:
                    case NOT_EQUALS:
                    case LESS_THAN:
                    case GREATER_THAN:
                    case LESS_THAN_OR_EQUAL:
                    case GREATER_THAN_OR_EQUAL:
                        final List<RexNode> operands = call.getOperands();
                        final RexNode op0 = operands.get(0);
                        final RexNode op1 = operands.get(1);
                        final boolean op0IsInputRef = op0 instanceof RexInputRef;
                        final boolean op1IsInputRef = op1 instanceof RexInputRef;
                        if (op0IsInputRef && op1IsInputRef) {
                            final RexInputRef ref0 = (RexInputRef) op0;
                            final RexInputRef ref1 = (RexInputRef) op1;
                            if (ref0.getIndex() > ref1.getIndex()) {
                                return requireNonNull(invert(rexBuilder, call));
                            }
                        } else if (!op0IsInputRef && op1IsInputRef) {
                            return requireNonNull(invert(rexBuilder, call));
                        }
                        break;
                    default:
                        break;
                }
            }
            return rex;
        }

        private RexNode and(Iterable<? extends RexNode> nodes) {
            return composeConjunction(rexBuilder, nodes);
        }

        private RexNode or(Iterable<? extends RexNode> nodes) {
            return composeDisjunction(rexBuilder, nodes);
        }
    }

    /** Transforms a list of expressions to the list of digests. */
    public static List<String> strings(List<RexNode> list) {
        return Util.transform(list, Object::toString);
    }

    /** Helps {@link org.apache.calcite.rex.RexUtil#toDnf}. */
    private static class DnfHelper {
        final RexBuilder rexBuilder;

        private DnfHelper(RexBuilder rexBuilder) {
            this.rexBuilder = rexBuilder;
        }

        public RexNode toDnf(RexNode rex) {
            final List<RexNode> operands;
            switch (rex.getKind()) {
                case AND:
                    operands = flattenAnd(((RexCall) rex).getOperands());
                    final RexNode head = operands.get(0);
                    final RexNode headDnf = toDnf(head);
                    final List<RexNode> headDnfs = RelOptUtil.disjunctions(headDnf);
                    final RexNode tail = and(Util.skip(operands));
                    final RexNode tailDnf = toDnf(tail);
                    final List<RexNode> tailDnfs = RelOptUtil.disjunctions(tailDnf);
                    final List<RexNode> list = new ArrayList<>();
                    for (RexNode h : headDnfs) {
                        for (RexNode t : tailDnfs) {
                            list.add(and(ImmutableList.of(h, t)));
                        }
                    }
                    return or(list);
                case OR:
                    operands = flattenOr(((RexCall) rex).getOperands());
                    return or(toDnfs(operands));
                case NOT:
                    final RexNode arg = ((RexCall) rex).getOperands().get(0);
                    switch (arg.getKind()) {
                        case NOT:
                            return toDnf(((RexCall) arg).getOperands().get(0));
                        case OR:
                            operands = ((RexCall) arg).getOperands();
                            return toDnf(and(Util.transform(flattenOr(operands), RexUtil::addNot)));
                        case AND:
                            operands = ((RexCall) arg).getOperands();
                            return toDnf(or(Util.transform(flattenAnd(operands), RexUtil::addNot)));
                        default:
                            return rex;
                    }
                default:
                    return rex;
            }
        }

        private List<RexNode> toDnfs(List<RexNode> nodes) {
            final List<RexNode> list = new ArrayList<>();
            for (RexNode node : nodes) {
                RexNode dnf = toDnf(node);
                switch (dnf.getKind()) {
                    case OR:
                        list.addAll(((RexCall) dnf).getOperands());
                        break;
                    default:
                        list.add(dnf);
                }
            }
            return list;
        }

        private RexNode and(Iterable<? extends RexNode> nodes) {
            return composeConjunction(rexBuilder, nodes);
        }

        private RexNode or(Iterable<? extends RexNode> nodes) {
            return composeDisjunction(rexBuilder, nodes);
        }
    }

    /**
     * Helper class that expands predicates from disjunctions (split by K).
     *
     * @param <K> The dimension used to split predicates in disjunctions. If you want to expand
     *     predicates that can be pushed down to a single table from the disjunction, K is {@link
     *     RelTableRef}; if you want to expand predicates that can be pushed down to Join inputs
     *     from the disjunction, K is string whose value is 'left' or 'right'.
     */
    public abstract static class ExpandDisjunctionHelper<K> {
        private final RelBuilder relBuilder;

        private final int maxNodeCount;

        // Used to record the number of redundant expressions expanded.
        private int expressionIncreaseAmount;

        public ExpandDisjunctionHelper(RelBuilder relBuilder, int maxNodeCount) {
            this.relBuilder = relBuilder;
            this.maxNodeCount = maxNodeCount;
        }

        public Map<K, RexNode> expand(RexNode condition) {
            try {
                this.expressionIncreaseAmount = 0;
                return expandDeep(condition);
            } catch (PlanTooComplexError e) {
                return new HashMap<>();
            }
        }

        /**
         * Expand predicates recursively that can be pushed down to a single K. As mentioned above,
         * K is the dimension used to split predicates in disjunctions, which can be {@link
         * RelTableRef} or string whose value is 'left' or 'right'.
         *
         * @param condition Predicate to be expanded
         * @return A map from a K to a (combined) predicate that can be pushed down and only depends
         *     on columns of K.
         */
        private Map<K, RexNode> expandDeep(RexNode condition) {
            final Map<K, RexNode> additionalConditions = new HashMap<>();

            if (canReturnEarly(condition, additionalConditions)) {
                return additionalConditions;
            }

            // Recursively expand the expression according to whether it is a conjunction
            // or a disjunction. If it is neither a disjunction nor a conjunction, it cannot
            // be expanded further and an empty Map is returned.
            switch (condition.getKind()) {
                case AND:
                    List<RexNode> andOperands =
                            RexUtil.flattenAnd(((RexCall) condition).getOperands());
                    for (RexNode andOperand : andOperands) {
                        Map<K, RexNode> operandResult = expandDeep(andOperand);
                        combinePredicatesUsingAnd(additionalConditions, operandResult);
                    }
                    break;
                case OR:
                    List<RexNode> orOperands =
                            RexUtil.flattenOr(((RexCall) condition).getOperands());
                    additionalConditions.putAll(expandDeep(orOperands.get(0)));
                    for (int i = 1; i < orOperands.size(); i++) {
                        Map<K, RexNode> operandResult = expandDeep(orOperands.get(i));
                        combinePredicatesUsingOr(additionalConditions, operandResult);

                        if (additionalConditions.isEmpty()) {
                            break;
                        }
                    }
                    break;
                default:
                    break;
            }

            return additionalConditions;
        }

        // If condition already belongs to a certain K, return early.
        protected abstract boolean canReturnEarly(
                RexNode condition, Map<K, RexNode> additionalConditions);

        /**
         * Combine predicates that depend on the same K using conjunctions. The result is returned
         * by modifying baseMap. For example:
         *
         * <p>baseMap: {k1: p1, k2: p2}
         *
         * <p>forMergeMap: {k1: p11, k3: p3}
         *
         * <p>result: {k1: p1 AND p11, k2: p2, k3: p3}
         *
         * @param baseMap Additional predicates that current conjunction has already saved
         * @param forMergeMap Additional predicates that current operand has expanded
         */
        private void combinePredicatesUsingAnd(
                Map<K, RexNode> baseMap, Map<K, RexNode> forMergeMap) {
            for (Map.Entry<K, RexNode> entry : forMergeMap.entrySet()) {
                final RexNode baseRex = baseMap.get(entry.getKey());
                RexNode mergedRex =
                        relBuilder.and(
                                entry.getValue(),
                                baseRex == null ? relBuilder.literal(true) : baseRex);
                int originalCount =
                        entry.getValue().nodeCount() + (baseRex == null ? 0 : baseRex.nodeCount());
                checkExpandCount(mergedRex.nodeCount() - originalCount);
                baseMap.put(entry.getKey(), mergedRex);
            }
        }

        /**
         * Combine predicates that depend on the same K using disjunctions. The result is returned
         * by modifying baseMap. For example:
         *
         * <p>baseMap: {k1: p1, k2: p2}
         *
         * <p>forMergeMap: {k1: p11, k3: p3}
         *
         * <p>result: {k1: p1 OR p11}
         *
         * @param baseMap Additional predicates that current disjunction has already saved
         * @param forMergeMap Additional predicates that current operand has expanded
         */
        private void combinePredicatesUsingOr(
                Map<K, RexNode> baseMap, Map<K, RexNode> forMergeMap) {
            if (baseMap.isEmpty()) {
                return;
            }

            Iterator<Map.Entry<K, RexNode>> iterator = baseMap.entrySet().iterator();
            while (iterator.hasNext()) {
                Map.Entry<K, RexNode> entry = iterator.next();
                final RexNode forMergeRex = forMergeMap.get(entry.getKey());
                if (forMergeRex == null) {
                    checkExpandCount(-entry.getValue().nodeCount());
                    iterator.remove();
                    continue;
                }
                RexNode mergedRex = relBuilder.or(entry.getValue(), forMergeRex);
                int originalCount = entry.getValue().nodeCount() + forMergeRex.nodeCount();
                checkExpandCount(mergedRex.nodeCount() - originalCount);
                entry.setValue(mergedRex);
            }
        }

        /**
         * Check whether the number of redundant expressions generated in the expansion exceeds the
         * limit.
         */
        protected void checkExpandCount(int changeCount) {
            expressionIncreaseAmount += changeCount;
            if (maxNodeCount > 0 && expressionIncreaseAmount > maxNodeCount) {
                throw new PlanTooComplexError();
            }
        }
    }

    /** Shuttle that adds {@code offset} to each {@link RexInputRef} in an expression. */
    private static class RexShiftShuttle extends RexShuttle {
        private final int offset;

        RexShiftShuttle(int offset) {
            this.offset = offset;
        }

        @Override
        public RexNode visitInputRef(RexInputRef input) {
            return new RexInputRef(input.getIndex() + offset, input.getType());
        }
    }

    /**
     * Visitor that throws {@link org.apache.calcite.util.Util.FoundOne} if applied to an expression
     * that contains a {@link RexCorrelVariable}.
     */
    private static class CorrelationFinder extends RexVisitorImpl<@Nullable Void> {
        static final CorrelationFinder INSTANCE = new CorrelationFinder(null);

        /**
         * Optional filter: when non-null, only correlation ids in this set trigger a match; when
         * null, every correlation id matches.
         */
        private final @Nullable Set<CorrelationId> ids;

        /**
         * Creates a CorrelationFinder.
         *
         * @param ids correlation ids to look for; pass {@code null} to match any {@link
         *     RexCorrelVariable} regardless of its id
         */
        private CorrelationFinder(@Nullable Set<CorrelationId> ids) {
            super(true);
            this.ids = ids;
        }

        @Override
        public Void visitCorrelVariable(RexCorrelVariable var) {
            if (ids == null || ids.contains(var.id)) {
                throw Util.FoundOne.NULL;
            }
            return null;
        }

        @Override
        public Void visitSubQuery(RexSubQuery subQuery) {
            if (!deep) {
                return null;
            }

            for (RexNode operand : subQuery.operands) {
                operand.accept(this);
            }

            Set<CorrelationId> used = RelOptUtil.getVariablesUsed(subQuery.rel);
            if (!used.isEmpty()) {
                if (ids == null) {
                    throw Util.FoundOne.NULL;
                }
                for (CorrelationId id : used) {
                    if (ids.contains(id)) {
                        throw Util.FoundOne.NULL;
                    }
                }
            }
            return null;
        }
    }

    /** Shuttle that fixes up an expression to match changes in nullability of input fields. */
    public static class FixNullabilityShuttle extends RexShuttle {
        private final List<RelDataType> typeList;
        private final RexBuilder rexBuilder;

        public FixNullabilityShuttle(RexBuilder rexBuilder, List<RelDataType> typeList) {
            this.typeList = typeList;
            this.rexBuilder = rexBuilder;
        }

        @Override
        public RexNode visitInputRef(RexInputRef ref) {
            final RelDataType rightType = typeList.get(ref.getIndex());
            final RelDataType refType = ref.getType();
            if (refType.equals(rightType)) {
                return ref;
            }
            final RelDataType refType2 =
                    rexBuilder
                            .getTypeFactory()
                            .createTypeWithNullability(refType, rightType.isNullable());
            if (refType2.equals(rightType)) {
                return new RexInputRef(ref.getIndex(), refType2);
            }
            throw new AssertionError("mismatched type " + ref + " " + rightType);
        }
    }

    /** Visitor that collects {@link RexSubQuery} expressions. */
    public static class SubQueryCollector extends RexVisitorImpl<@Nullable Void> {
        private final List<RexSubQuery> subQueries;

        /**
         * Creates a collector.
         *
         * @param deep Whether to visit expression operands; relational expressions inside
         *     sub-queries are never visited
         */
        public SubQueryCollector(boolean deep) {
            super(deep);
            this.subQueries = new ArrayList<>();
        }

        @Override
        public Void visitSubQuery(RexSubQuery subQuery) {
            subQueries.add(subQuery);
            return super.visitSubQuery(subQuery);
        }

        /**
         * Returns an immutable snapshot of the sub-queries collected so far, in visitation order.
         */
        public List<RexSubQuery> getSubQueries() {
            return ImmutableList.copyOf(subQueries);
        }

        /**
         * Collects {@link RexSubQuery} expressions in the projection list of a given {@link
         * Project}.
         *
         * @param project Project whose expressions are visited
         * @param deep Whether to recursively visit expression operands; if false, collects only
         *     top-level {@link RexSubQuery} expressions in the projection list
         */
        public static List<RexSubQuery> collect(Project project, boolean deep) {
            SubQueryCollector subQueryCollector = new SubQueryCollector(deep);
            for (RexNode node : project.getProjects()) {
                node.accept(subQueryCollector);
            }
            return subQueryCollector.subQueries;
        }
    }

    /**
     * Visitor that throws {@link org.apache.calcite.util.Util.FoundOne} if applied to an expression
     * that contains a {@link RexSubQuery}.
     */
    public static class SubQueryFinder extends RexVisitorImpl<@Nullable Void> {
        public static final SubQueryFinder INSTANCE = new SubQueryFinder();
        private final @Nullable SqlKind kind;

        @SuppressWarnings("Guava")
        @Deprecated // to be removed before 2.0
        public static final com.google.common.base.Predicate<Project> PROJECT_PREDICATE =
                SubQueryFinder::containsSubQuery;

        @SuppressWarnings("Guava")
        @Deprecated // to be removed before 2.0
        public static final Predicate<Filter> FILTER_PREDICATE = SubQueryFinder::containsSubQuery;

        @SuppressWarnings("Guava")
        @Deprecated // to be removed before 2.0
        public static final com.google.common.base.Predicate<Join> JOIN_PREDICATE =
                SubQueryFinder::containsSubQuery;

        private SubQueryFinder() {
            this(null);
        }

        private SubQueryFinder(@Nullable SqlKind kind) {
            super(true);
            this.kind = kind;
        }

        /** Returns whether a {@link Project} contains a sub-query. */
        public static boolean containsSubQuery(Project project) {
            for (RexNode node : project.getProjects()) {
                try {
                    node.accept(INSTANCE);
                } catch (Util.FoundOne e) {
                    return true;
                }
            }
            return false;
        }

        /** Returns whether a {@link Filter} contains a sub-query. */
        public static boolean containsSubQuery(Filter filter) {
            try {
                filter.getCondition().accept(INSTANCE);
                return false;
            } catch (Util.FoundOne e) {
                return true;
            }
        }

        /** Returns whether a {@link Join} contains a sub-query. */
        public static boolean containsSubQuery(Join join) {
            try {
                join.getCondition().accept(INSTANCE);
                return false;
            } catch (Util.FoundOne e) {
                return true;
            }
        }

        @Override
        public Void visitSubQuery(RexSubQuery subQuery) {
            if (kind == null || subQuery.getKind() == kind) {
                throw new Util.FoundOne(subQuery);
            }
            return super.visitSubQuery(subQuery);
        }

        public static @Nullable RexSubQuery find(Iterable<RexNode> nodes) {
            for (RexNode node : nodes) {
                try {
                    node.accept(INSTANCE);
                } catch (Util.FoundOne e) {
                    return (RexSubQuery) e.getNode();
                }
            }
            return null;
        }

        public static @Nullable RexSubQuery find(RexNode node) {
            try {
                node.accept(INSTANCE);
                return null;
            } catch (Util.FoundOne e) {
                return (RexSubQuery) e.getNode();
            }
        }

        /** Returns the first sub-query of the given kind, or {@code null}. */
        public static @Nullable RexSubQuery find(RexNode node, SqlKind kind) {
            try {
                node.accept(new SubQueryFinder(kind));
                return null;
            } catch (Util.FoundOne e) {
                return (RexSubQuery) e.getNode();
            }
        }
    }

    /**
     * Deep expressions simplifier.
     *
     * <p>This class is broken because it does not change the value of {@link RexUnknownAs} as it
     * recurses into an expression. Do not use.
     */
    @Deprecated // to be removed before 2.0
    public static class ExprSimplifier extends RexShuttle {
        private final RexSimplify simplify;
        private final Map<RexNode, RexUnknownAs> unknownAsMap = new HashMap<>();
        private final RexUnknownAs unknownAs;
        private final boolean matchNullability;

        public ExprSimplifier(RexSimplify simplify) {
            this(simplify, RexUnknownAs.UNKNOWN, true);
        }

        public ExprSimplifier(RexSimplify simplify, boolean matchNullability) {
            this(simplify, RexUnknownAs.UNKNOWN, matchNullability);
        }

        public ExprSimplifier(
                RexSimplify simplify, RexUnknownAs unknownAs, boolean matchNullability) {
            this.simplify = simplify;
            this.unknownAs = unknownAs;
            this.matchNullability = matchNullability;
        }

        @Override
        public RexNode visitCall(RexCall call) {
            RexUnknownAs unknownAs = this.unknownAs;
            switch (unknownAs) {
                case FALSE:
                    switch (call.getKind()) {
                        case AND:
                        case CASE:
                            // Default value is used for top operator
                            unknownAs = unknownAsMap.getOrDefault(call, RexUnknownAs.FALSE);
                            break;
                        default:
                            unknownAs = RexUnknownAs.FALSE;
                    }
                    for (RexNode operand : call.operands) {
                        this.unknownAsMap.put(operand, unknownAs);
                    }
                    break;
                default:
                    break;
            }
            RexNode node = super.visitCall(call);
            RexNode simplifiedNode = simplify.simplify(node, unknownAs);
            if (node == simplifiedNode) {
                return node;
            }
            if (simplifiedNode.getType().equals(call.getType())) {
                return simplifiedNode;
            }
            return simplify.rexBuilder.makeCast(
                    call.getType(), simplifiedNode, matchNullability, false);
        }
    }

    /** Visitor that tells whether a node matching a particular description exists in a tree. */
    public abstract static class RexFinder extends RexVisitorImpl<@Nullable Void> {
        RexFinder() {
            super(true);
        }

        /** Returns whether a {@link Project} contains the kind of expression we seek. */
        public boolean inProject(Project project) {
            return anyContain(project.getProjects());
        }

        /** Returns not {@link #inProject(Project)}. */
        public boolean notInProject(Project project) {
            return !inProject(project);
        }

        /** Returns whether a {@link Filter} contains the kind of expression we seek. */
        public boolean inFilter(Filter filter) {
            return contains(filter.getCondition());
        }

        /** Returns not {@link #inFilter(Filter)}. */
        public boolean notInFilter(Filter filter) {
            return !inFilter(filter);
        }

        /** Returns whether a {@link Calc} contains the kind of expression we seek. */
        public boolean inCalc(Calc calc) {
            return inProgram(calc.getProgram());
        }

        /** Returns not {@link #inCalc(Calc)}. */
        public boolean notInCalc(Calc calc) {
            return !inCalc(calc);
        }

        /** Returns whether a {@link RexProgram} contains the kind of expression we seek. */
        public boolean inProgram(RexProgram program) {
            return anyContain(program.getExprList());
        }

        /** Returns whether a {@link Join} contains the kind of expression we seek. */
        public boolean inJoin(Join join) {
            return contains(join.getCondition());
        }

        /** Returns not {@link #inJoin(Join)}. */
        public boolean notInJoin(Join join) {
            return !inJoin(join);
        }

        /** Returns whether the given expression contains what this RexFinder seeks. */
        public boolean contains(RexNode node) {
            try {
                node.accept(RexFinder.this);
                return false;
            } catch (Util.FoundOne e) {
                return true;
            }
        }

        /** Returns whether any of the given expressions contain what this RexFinder seeks. */
        public boolean anyContain(Iterable<? extends RexNode> nodes) {
            try {
                for (RexNode node : nodes) {
                    node.accept(RexFinder.this);
                }
                return false;
            } catch (Util.FoundOne e) {
                return true;
            }
        }
    }

    /**
     * Converts a {@link Range} to a {@link RexNode} expression.
     *
     * @param <C> Value type
     */
    private static class RangeToRex<C extends Comparable<C>> implements RangeSets.Consumer<C> {
        private final SqlParserPos pos;
        private final List<RexNode> list;
        private final RexBuilder rexBuilder;
        private final RelDataType type;
        private final RexNode ref;

        RangeToRex(
                SqlParserPos pos,
                RexNode ref,
                List<RexNode> list,
                RexBuilder rexBuilder,
                RelDataType type) {
            this.pos = requireNonNull(pos, "pos");
            this.ref = requireNonNull(ref, "ref");
            this.list = requireNonNull(list, "list");
            this.rexBuilder = requireNonNull(rexBuilder, "rexBuilder");
            this.type = requireNonNull(type, "type");
        }

        private void addAnd(RexNode... nodes) {
            list.add(rexBuilder.makeCall(pos, SqlStdOperatorTable.AND, nodes));
        }

        private RexNode op(SqlOperator op, C value) {
            return rexBuilder.makeCall(
                    pos, op, ref, rexBuilder.makeLiteral(value, type, true, true));
        }

        @Override
        public void all() {
            list.add(rexBuilder.makeLiteral(true));
        }

        @Override
        public void atLeast(C lower) {
            list.add(op(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, lower));
        }

        @Override
        public void atMost(C upper) {
            list.add(op(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, upper));
        }

        @Override
        public void greaterThan(C lower) {
            list.add(op(SqlStdOperatorTable.GREATER_THAN, lower));
        }

        @Override
        public void lessThan(C upper) {
            list.add(op(SqlStdOperatorTable.LESS_THAN, upper));
        }

        @Override
        public void singleton(C value) {
            list.add(op(SqlStdOperatorTable.EQUALS, value));
        }

        @Override
        public void closed(C lower, C upper) {
            addAnd(
                    op(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, lower),
                    op(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, upper));
        }

        @Override
        public void closedOpen(C lower, C upper) {
            addAnd(
                    op(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, lower),
                    op(SqlStdOperatorTable.LESS_THAN, upper));
        }

        @Override
        public void openClosed(C lower, C upper) {
            addAnd(
                    op(SqlStdOperatorTable.GREATER_THAN, lower),
                    op(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, upper));
        }

        @Override
        public void open(C lower, C upper) {
            addAnd(
                    op(SqlStdOperatorTable.GREATER_THAN, lower),
                    op(SqlStdOperatorTable.LESS_THAN, upper));
        }
    }

    /**
     * Shuttle that expands calls to {@link org.apache.calcite.sql.fun.SqlStdOperatorTable#SEARCH}.
     *
     * <p>Calls whose complexity is greater than {@link #maxComplexity} are retained (not expanded).
     */
    private static class SearchExpandingShuttle extends RexShuttle {
        private final RexBuilder rexBuilder;
        private final @Nullable RexProgram program;
        private final int maxComplexity;
        private RexUnknownAs unknownAs;

        SearchExpandingShuttle(
                @Nullable RexProgram program,
                RexBuilder rexBuilder,
                int maxComplexity,
                RexUnknownAs unknownAs) {
            this.program = program;
            this.rexBuilder = rexBuilder;
            this.maxComplexity = maxComplexity;
            this.unknownAs = requireNonNull(unknownAs, "unknownAs");
        }

        @Override
        public RexNode visitCall(RexCall call) {
            final boolean[] update = {false};
            final List<RexNode> clonedOperands;
            switch (call.getKind()) {
                // Flatten AND/OR operands.
                case OR:
                    clonedOperands = visitList(call.operands, update);
                    if (update[0]) {
                        return composeDisjunction(rexBuilder, clonedOperands);
                    } else {
                        return call;
                    }
                case AND:
                    clonedOperands = visitList(call.operands, update);
                    if (update[0]) {
                        return composeConjunction(rexBuilder, clonedOperands);
                    } else {
                        return call;
                    }
                case NOT:
                    // The context flips when we descend through NOT: UNKNOWN is treated
                    // as 'unknownAs' outside NOT and as 'unknownAs.negate()' inside.
                    // This preserves the null behavior of inner SEARCH calls; for
                    // example, with $0 = NULL, in a context that treats UNKNOWN as
                    // FALSE, NOT(SEARCH($0, Sarg[[0..100]; NULL AS FALSE])) is TRUE,
                    // which requires the inner SEARCH (evaluated in a context that
                    // treats UNKNOWN as TRUE) to keep its 'IS NOT NULL' guard.
                    return visitCall(call, unknownAs.negate());
                case SEARCH:
                    final RexNode ref = call.operands.get(0);
                    final RexLiteral literal = (RexLiteral) deref(program, call.operands.get(1));
                    final Sarg sarg = requireNonNull(literal.getValueAs(Sarg.class), "Sarg");
                    if (maxComplexity < 0 || sarg.complexity() < maxComplexity) {
                        return sargRef(
                                call.pos, rexBuilder, ref, sarg, literal.getType(), unknownAs);
                    }
                // Sarg is complex (therefore useful); fall through
                default:
                    // In any other call, the operand is either used as a value (e.g. a
                    // branch of a CASE, where FALSE and UNKNOWN are distinguishable) or
                    // its UNKNOWN values are collapsed (e.g. IS FALSE); the context's
                    // treatment of UNKNOWN no longer applies, so expand inner SEARCH
                    // calls faithfully.
                    return visitCall(call, RexUnknownAs.UNKNOWN);
            }
        }

        /**
         * Visits a call, expanding SEARCH calls in its operands in a context that treats UNKNOWN as
         * {@code contextUnknownAs}.
         */
        private RexNode visitCall(RexCall call, RexUnknownAs contextUnknownAs) {
            if (contextUnknownAs == unknownAs) {
                return super.visitCall(call);
            }
            final RexUnknownAs restoreUnknownAs = this.unknownAs;
            this.unknownAs = contextUnknownAs;
            try {
                return super.visitCall(call);
            } finally {
                this.unknownAs = restoreUnknownAs;
            }
        }
    }
}
