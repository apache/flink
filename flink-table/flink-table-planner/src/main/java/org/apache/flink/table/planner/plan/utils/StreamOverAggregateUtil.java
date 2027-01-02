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

import org.apache.flink.table.api.TableException;
import org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable;
import org.apache.flink.table.planner.plan.nodes.exec.spec.OverSpec;
import org.apache.flink.table.planner.plan.nodes.exec.spec.SortSpec;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rex.RexWindowBound;
import org.apache.calcite.sql.SqlKind;

import java.util.EnumSet;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.flink.table.types.logical.utils.LogicalTypeChecks.isProctimeAttribute;
import static org.apache.flink.table.types.logical.utils.LogicalTypeChecks.isRowtimeAttribute;

/**
 * Checks whether a streaming OVER aggregate can run. The physical rules call it during
 * optimization, so an unsupported OVER window fails before a plan is compiled. The exec nodes call
 * it again for compiled plans loaded via {@code loadPlan}, which bypasses optimization.
 */
public final class StreamOverAggregateUtil {

    // Mirrors the stream mode checks in AggFunctionFactory. APPROX_COUNT_DISTINCT has the kind
    // COUNT, so validate checks it by operator.
    private static final Set<SqlKind> UNSUPPORTED_FUNCTIONS =
            EnumSet.of(SqlKind.LEAD, SqlKind.CUME_DIST, SqlKind.PERCENT_RANK, SqlKind.NTILE);

    private static final String ALTERNATIVES = "Alternatively, run the query in batch mode.";

    private static final String TOP_N_HINT =
            " To keep the first N rows of each partition, use a Top-N query (filter on the"
                    + " ROW_NUMBER() result, such as WHERE rn <= N), which supports any sort"
                    + " order.";

    private static final String TIME_ATTRIBUTE =
            " A time attribute is an event-time column (a TIMESTAMP or TIMESTAMP_LTZ column with"
                    + " a WATERMARK) or a processing-time column.";

    private StreamOverAggregateUtil() {}

    /**
     * Throws a {@link TableException} if the streaming runtime cannot execute the OVER aggregate.
     *
     * @param overSpec the OVER aggregate
     * @param inputType the input row type of the OVER aggregate
     * @param isPythonAggregate whether the aggregate calls are Python UDAFs
     */
    public static void validate(OverSpec overSpec, RowType inputType, boolean isPythonAggregate) {
        if (overSpec.getGroups().size() > 1) {
            throw new TableException(
                    "All OVER aggregates of a streaming query must use the same window.");
        }
        final OverSpec.GroupSpec group = overSpec.getGroups().get(0);
        // Calcite's Window.Group#getAggregateCalls drops the approximate flag, so the call would
        // run as a plain COUNT. Batch mode has the same problem, so check this before any message
        // that suggests it.
        if (group.getAggCalls().stream()
                .anyMatch(
                        call ->
                                call.getAggregation()
                                        == FlinkSqlOperatorTable.APPROX_COUNT_DISTINCT)) {
            throw new TableException(
                    "APPROX_COUNT_DISTINCT is not supported in streaming OVER windows. Use"
                            + " COUNT(DISTINCT ...) instead.");
        }
        final SortSpec sort = group.getSort();
        final String topNHint = isRowNumberOnly(group) ? TOP_N_HINT : "";

        if (sort.getFieldSize() != 1) {
            throw new TableException(
                    String.format(
                            "A streaming OVER window must be ordered by exactly one column, but %s."
                                    + "%s %s",
                            describeOrderBy(sort, inputType), topNHint, ALTERNATIVES));
        }

        final int orderKey = sort.getFieldIndices()[0];
        final String column = SortUtil.describeSortKey(inputType.getFieldNames().get(orderKey));
        final LogicalType orderKeyType = inputType.getTypeAt(orderKey);
        if (!sort.getFieldSpec(0).getIsAscendingOrder()) {
            throw new TableException(
                    String.format(
                            "A streaming OVER window must be ordered in ascending order, but %s is"
                                    + " ordered descending.%s %s",
                            column, topNHint, ALTERNATIVES));
        }

        final boolean isTimeAttribute =
                isRowtimeAttribute(orderKeyType) || isProctimeAttribute(orderKeyType);
        final RexWindowBound lowerBound = group.getLowerBound();
        final RexWindowBound upperBound = group.getUpperBound();

        if (isPythonAggregate) {
            if (!isTimeAttribute) {
                throw new TableException(
                        String.format(
                                "A streaming OVER window with Python UDAFs must be ordered by a"
                                        + " time attribute, but %s is %s.%s %s",
                                column,
                                orderKeyType.asSummaryString(),
                                TIME_ATTRIBUTE,
                                ALTERNATIVES));
            }
            if (lowerBound.isPreceding() && lowerBound.isUnbounded()) {
                throw new TableException(
                        "A streaming OVER window with Python UDAFs does not support UNBOUNDED"
                                + " PRECEDING. Use a bounded frame such as ROWS BETWEEN 10"
                                + " PRECEDING AND CURRENT ROW. "
                                + ALTERNATIVES);
            }
            if (!upperBound.isCurrentRow()) {
                throw new TableException(
                        "A streaming OVER window with Python UDAFs must end at CURRENT ROW. "
                                + ALTERNATIVES);
            }
        } else {
            if (!lowerBound.isPreceding() || !upperBound.isCurrentRow()) {
                throw new TableException(
                        "A streaming OVER window must start at UNBOUNDED PRECEDING or at an offset"
                                + " PRECEDING, and end at CURRENT ROW. "
                                + ALTERNATIVES);
            }
            if (!lowerBound.isUnbounded() && !isTimeAttribute) {
                throw new TableException(
                        String.format(
                                "A streaming OVER window with an offset PRECEDING must be ordered"
                                        + " by a time attribute, but %s is %s.%s Use UNBOUNDED"
                                        + " PRECEDING instead. %s",
                                column,
                                orderKeyType.asSummaryString(),
                                TIME_ATTRIBUTE,
                                ALTERNATIVES));
            }
            for (AggregateCall call : group.getAggCalls()) {
                if (UNSUPPORTED_FUNCTIONS.contains(call.getAggregation().getKind())) {
                    throw new TableException(
                            String.format(
                                    "%s is not supported in streaming OVER windows. %s",
                                    call.getAggregation().getName(), ALTERNATIVES));
                }
            }
        }
    }

    /** Whether the window is a candidate for a Top-N query, see {@code FlinkLogicalRankRule}. */
    private static boolean isRowNumberOnly(OverSpec.GroupSpec group) {
        return group.getAggCalls().size() == 1
                && group.getAggCalls().get(0).getAggregation().getKind() == SqlKind.ROW_NUMBER;
    }

    private static String describeOrderBy(SortSpec sort, RowType inputType) {
        if (sort.getFieldSize() == 0) {
            return "it has no ORDER BY clause";
        }
        return "it is ordered by "
                + IntStream.of(sort.getFieldIndices())
                        .mapToObj(i -> describeKeyInList(inputType.getFieldNames().get(i)))
                        .collect(Collectors.joining(", "));
    }

    private static String describeKeyInList(String column) {
        return SortUtil.isGeneratedSortKeyName(column) ? "an expression" : "'" + column + "'";
    }
}
