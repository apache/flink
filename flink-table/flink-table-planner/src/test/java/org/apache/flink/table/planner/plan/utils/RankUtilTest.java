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

import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.planner.calcite.FlinkRexBuilder;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.calcite.FlinkTypeSystem;
import org.apache.flink.table.runtime.operators.rank.ConstantRankRange;
import org.apache.flink.table.runtime.operators.rank.ConstantRankRangeWithoutEnd;
import org.apache.flink.table.runtime.operators.rank.RankRange;

import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import scala.Option;
import scala.Tuple2;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests {@link RankUtil#extractRankRange}.
 *
 * <p>The rank filter is dropped once it is turned into a rank range, so the range must select
 * exactly the ranks that the filter selects. The tests check this against an oracle: for every
 * operator, operand side and literal, the ranks inside the extracted range must equal the ranks
 * that satisfy the comparison, evaluated with exact {@link BigDecimal} arithmetic.
 */
class RankUtilTest {

    /** Ranks 1..MAX_RANK are compared against the oracle. */
    private static final long MAX_RANK = 40;

    private static final FlinkTypeFactory TYPE_FACTORY =
            new FlinkTypeFactory(
                    Thread.currentThread().getContextClassLoader(), FlinkTypeSystem.INSTANCE);

    private static final RexBuilder REX_BUILDER = new FlinkRexBuilder(TYPE_FACTORY);

    private static final SqlOperator[] COMPARISONS = {
        SqlStdOperatorTable.LESS_THAN,
        SqlStdOperatorTable.LESS_THAN_OR_EQUAL,
        SqlStdOperatorTable.GREATER_THAN,
        SqlStdOperatorTable.GREATER_THAN_OR_EQUAL,
        SqlStdOperatorTable.EQUALS
    };

    private static final String[] DECIMAL_LITERALS = {"-1.5", "0.5", "1", "1.0", "2.5"};

    /** Values that a DOUBLE represents exactly enough for the oracle to agree with the planner. */
    private static final String[] DOUBLE_LITERALS = {
        "1",
        "2.5",
        // The doubles next to a whole number. Rounding them to fewer digits would move them onto
        // the whole number and select the wrong ranks.
        "1.0000000000000002",
        "2.9999999999999996"
    };

    /** Literals at and beyond the range of a long. */
    private static final String[] OUT_OF_LONG_RANGE_LITERALS = {
        "9223372036854775807", "9223372036854775808", "-9223372036854775808", "-9223372036854775809"
    };

    private enum LiteralType {
        INTEGER,
        BIGINT,
        DECIMAL,
        DOUBLE
    }

    static Stream<Arguments> singleBoundCases() {
        final List<Arguments> cases = new ArrayList<>();
        for (SqlOperator operator : COMPARISONS) {
            for (boolean rankOnLeft : new boolean[] {true, false}) {
                for (String literal : DECIMAL_LITERALS) {
                    cases.add(Arguments.of(operator, rankOnLeft, LiteralType.DECIMAL, literal));
                    if (new BigDecimal(literal).stripTrailingZeros().scale() <= 0) {
                        cases.add(Arguments.of(operator, rankOnLeft, LiteralType.BIGINT, literal));
                        cases.add(Arguments.of(operator, rankOnLeft, LiteralType.INTEGER, literal));
                    }
                }
                for (String literal : DOUBLE_LITERALS) {
                    cases.add(Arguments.of(operator, rankOnLeft, LiteralType.DOUBLE, literal));
                }
                for (String literal : OUT_OF_LONG_RANGE_LITERALS) {
                    cases.add(Arguments.of(operator, rankOnLeft, LiteralType.DECIMAL, literal));
                }
            }
        }
        return cases.stream();
    }

    @ParameterizedTest(name = "{index}: rank on left={1}, {0} {2} {3}")
    @MethodSource("singleBoundCases")
    void testSingleBoundSelectsExactlyTheMatchingRanks(
            SqlOperator operator, boolean rankOnLeft, LiteralType type, String literal) {
        final BigDecimal bound = new BigDecimal(literal);
        final RexNode predicate = comparison(operator, rankOnLeft, literal(type, literal));

        final Tuple2<Option<RankRange>, Option<RexNode>> extracted = extract(predicate);

        if (extracted._1().isEmpty()) {
            // The filter must stay in place, and this is only acceptable where no rank range can
            // express the bound exactly.
            assertThat(extracted._2().isDefined()).as("remaining predicate").isTrue();
            assertThat(hasNoExactRankRange(operator, bound))
                    .as("falling back to no rank range for %s %s", operator.getKind(), literal)
                    .isTrue();
        } else {
            assertThat(extracted._2().isEmpty()).as("remaining predicate").isTrue();
            assertThat(rankedInside(extracted._1().get()))
                    .as("ranks selected by the extracted range")
                    .isEqualTo(ranksSatisfying(operator.getKind(), rankOnLeft, bound));
        }
    }

    static Stream<Arguments> twoBoundCases() {
        final SqlOperator[] lowerOperators = {
            SqlStdOperatorTable.GREATER_THAN, SqlStdOperatorTable.GREATER_THAN_OR_EQUAL
        };
        final SqlOperator[] upperOperators = {
            SqlStdOperatorTable.LESS_THAN, SqlStdOperatorTable.LESS_THAN_OR_EQUAL
        };
        final String[] lowerLiterals = {"0.5", "2"};
        final String[] upperLiterals = {"2.5", "10"};
        final List<Arguments> cases = new ArrayList<>();
        for (SqlOperator lowerOperator : lowerOperators) {
            for (String lower : lowerLiterals) {
                for (SqlOperator upperOperator : upperOperators) {
                    for (String upper : upperLiterals) {
                        cases.add(Arguments.of(lowerOperator, lower, upperOperator, upper));
                    }
                }
            }
        }
        return cases.stream();
    }

    @ParameterizedTest(name = "{index}: rn {0} {1} AND rn {2} {3}")
    @MethodSource("twoBoundCases")
    void testLowerAndUpperBound(
            SqlOperator lowerOperator, String lower, SqlOperator upperOperator, String upper) {
        final RexNode predicate =
                REX_BUILDER.makeCall(
                        SqlStdOperatorTable.AND,
                        comparison(lowerOperator, true, literal(LiteralType.DECIMAL, lower)),
                        comparison(upperOperator, true, literal(LiteralType.DECIMAL, upper)));

        final Tuple2<Option<RankRange>, Option<RexNode>> extracted = extract(predicate);

        assertThat(extracted._1().isDefined()).as("rank range").isTrue();
        assertThat(extracted._2().isEmpty()).as("remaining predicate").isTrue();
        final Set<Long> expected = ranksSatisfying(lowerOperator.getKind(), true, bd(lower));
        expected.retainAll(ranksSatisfying(upperOperator.getKind(), true, bd(upper)));
        assertThat(rankedInside(extracted._1().get())).isEqualTo(expected);
    }

    @Test
    void testRanksAreUnchangedForWholeNumbers() {
        // Whole-number bounds must keep the ranges that they produced before fractional bounds
        // were supported.
        assertRange(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, LiteralType.INTEGER, "10", 1, 10);
        assertRange(SqlStdOperatorTable.LESS_THAN, LiteralType.INTEGER, "10", 1, 9);
        assertRange(SqlStdOperatorTable.EQUALS, LiteralType.INTEGER, "3", 3, 3);
        assertRange(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, LiteralType.DECIMAL, "1.0", 1, 1);
        assertRange(SqlStdOperatorTable.LESS_THAN, LiteralType.DECIMAL, "2.5", 1, 2);
        assertRange(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, LiteralType.DOUBLE, "1", 1, 1);
    }

    @Test
    void testNullBoundIsNotARankRange() {
        final RexNode nullBound =
                REX_BUILDER.makeNullLiteral(
                        TYPE_FACTORY.createTypeWithNullability(
                                TYPE_FACTORY.createSqlType(SqlTypeName.INTEGER), true));

        final Tuple2<Option<RankRange>, Option<RexNode>> extracted =
                extract(comparison(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, true, nullBound));

        assertThat(extracted._1().isEmpty()).isTrue();
        assertThat(extracted._2().isDefined()).isTrue();
    }

    static Stream<Arguments> nonFiniteBoundCases() {
        final List<Arguments> cases = new ArrayList<>();
        for (SqlOperator operator : COMPARISONS) {
            for (boolean rankOnLeft : new boolean[] {true, false}) {
                for (double bound :
                        new double[] {
                            Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY
                        }) {
                    cases.add(Arguments.of(operator.getName(), rankOnLeft, operator, bound));
                }
            }
        }
        return cases.stream();
    }

    @ParameterizedTest(name = "{index}: rank on left={1}, {0} {3}")
    @MethodSource("nonFiniteBoundCases")
    void testNonFiniteDoubleBoundIsNotARankRange(
            String name, boolean rankOnLeft, SqlOperator operator, double bound) {
        final RexNode literal =
                REX_BUILDER.makeApproxLiteral(
                        bound, TYPE_FACTORY.createSqlType(SqlTypeName.DOUBLE));

        final Tuple2<Option<RankRange>, Option<RexNode>> extracted =
                extract(comparison(operator, rankOnLeft, literal));

        assertThat(extracted._1().isEmpty()).isTrue();
        assertThat(extracted._2().isDefined()).isTrue();
    }

    @Test
    void testRemainingPredicateIsKept() {
        final RexNode rank =
                REX_BUILDER.makeInputRef(TYPE_FACTORY.createSqlType(SqlTypeName.BIGINT), 0);
        final RexNode other =
                REX_BUILDER.makeInputRef(TYPE_FACTORY.createSqlType(SqlTypeName.INTEGER), 1);
        final RexNode otherPredicate =
                REX_BUILDER.makeCall(
                        SqlStdOperatorTable.EQUALS,
                        other,
                        REX_BUILDER.makeExactLiteral(BigDecimal.valueOf(5)));
        final RexNode predicate =
                REX_BUILDER.makeCall(
                        SqlStdOperatorTable.AND,
                        REX_BUILDER.makeCall(
                                SqlStdOperatorTable.LESS_THAN_OR_EQUAL,
                                rank,
                                literal(LiteralType.DECIMAL, "1.5")),
                        otherPredicate);

        final Tuple2<Option<RankRange>, Option<RexNode>> extracted = extract(predicate);

        assertThat(rankedInside(extracted._1().get())).containsExactly(1L);
        assertThat(extracted._2().get()).isEqualTo(otherPredicate);
    }

    private static void assertRange(
            SqlOperator operator, LiteralType type, String literal, long start, long end) {
        final Tuple2<Option<RankRange>, Option<RexNode>> extracted =
                extract(comparison(operator, true, literal(type, literal)));
        assertThat(extracted._1().isDefined()).isTrue();
        final ConstantRankRange range = (ConstantRankRange) extracted._1().get();
        assertThat(range.getRankStart()).isEqualTo(start);
        assertThat(range.getRankEnd()).isEqualTo(end);
    }

    private static Tuple2<Option<RankRange>, Option<RexNode>> extract(RexNode predicate) {
        return RankUtil.extractRankRange(
                predicate,
                0,
                REX_BUILDER,
                TableConfig.getDefault(),
                Thread.currentThread().getContextClassLoader());
    }

    private static RexNode comparison(SqlOperator operator, boolean rankOnLeft, RexNode literal) {
        final RexNode rank =
                REX_BUILDER.makeInputRef(TYPE_FACTORY.createSqlType(SqlTypeName.BIGINT), 0);
        return rankOnLeft
                ? REX_BUILDER.makeCall(operator, rank, literal)
                : REX_BUILDER.makeCall(operator, literal, rank);
    }

    private static RexNode literal(LiteralType type, String value) {
        final BigDecimal decimal = new BigDecimal(value);
        switch (type) {
            case INTEGER:
                return REX_BUILDER.makeExactLiteral(
                        decimal, TYPE_FACTORY.createSqlType(SqlTypeName.INTEGER));
            case BIGINT:
                return REX_BUILDER.makeExactLiteral(
                        decimal, TYPE_FACTORY.createSqlType(SqlTypeName.BIGINT));
            case DECIMAL:
                return REX_BUILDER.makeExactLiteral(
                        decimal,
                        TYPE_FACTORY.createSqlType(
                                SqlTypeName.DECIMAL,
                                Math.max(decimal.precision(), decimal.scale() + 1),
                                Math.max(decimal.scale(), 0)));
            case DOUBLE:
                return REX_BUILDER.makeApproxLiteral(
                        decimal, TYPE_FACTORY.createSqlType(SqlTypeName.DOUBLE));
            default:
                throw new IllegalArgumentException(String.valueOf(type));
        }
    }

    private static BigDecimal bd(String value) {
        return new BigDecimal(value);
    }

    /** The ranks in 1..MAX_RANK that satisfy {@code rank <kind> bound} (or the mirror image). */
    private static Set<Long> ranksSatisfying(SqlKind kind, boolean rankOnLeft, BigDecimal bound) {
        final Set<Long> ranks = new TreeSet<>();
        for (long rank = 1; rank <= MAX_RANK; rank++) {
            final int cmp =
                    rankOnLeft
                            ? BigDecimal.valueOf(rank).compareTo(bound)
                            : bound.compareTo(BigDecimal.valueOf(rank));
            if (holds(kind, cmp)) {
                ranks.add(rank);
            }
        }
        return ranks;
    }

    private static boolean holds(SqlKind kind, int cmp) {
        switch (kind) {
            case LESS_THAN:
                return cmp < 0;
            case LESS_THAN_OR_EQUAL:
                return cmp <= 0;
            case GREATER_THAN:
                return cmp > 0;
            case GREATER_THAN_OR_EQUAL:
                return cmp >= 0;
            case EQUALS:
                return cmp == 0;
            default:
                throw new IllegalArgumentException(kind.name());
        }
    }

    /** The ranks in 1..MAX_RANK that lie inside the extracted range. */
    private static Set<Long> rankedInside(RankRange range) {
        final long start;
        final long end;
        if (range instanceof ConstantRankRange) {
            start = ((ConstantRankRange) range).getRankStart();
            end = ((ConstantRankRange) range).getRankEnd();
        } else if (range instanceof ConstantRankRangeWithoutEnd) {
            // The class exposes no getter, its string form is "rankStart=<start>".
            start = Long.parseLong(range.toString().substring("rankStart=".length()));
            end = Long.MAX_VALUE;
        } else {
            throw new IllegalArgumentException("Unexpected rank range " + range);
        }
        final Set<Long> ranks = new TreeSet<>();
        for (long rank = 1; rank <= MAX_RANK; rank++) {
            if (rank >= start && rank <= end) {
                ranks.add(rank);
            }
        }
        return ranks;
    }

    /**
     * Whether a bound has no exact rank range: a fractional value that an equality never matches,
     * or a value so large that the derived bound does not fit into a long.
     */
    private static boolean hasNoExactRankRange(SqlOperator operator, BigDecimal bound) {
        final boolean fractionalEquality =
                operator.getKind() == SqlKind.EQUALS && bound.stripTrailingZeros().scale() > 0;
        final boolean outOfLongRange =
                bound.abs().compareTo(BigDecimal.valueOf(Long.MAX_VALUE)) >= 0;
        return fractionalEquality || outOfLongRange;
    }
}
