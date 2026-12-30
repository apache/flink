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

import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.runtime.operators.join.stream.keyselector.AttributeBasedJoinKeyExtractor.ConditionAttributeRef;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;

import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.checkerframework.checker.nullness.qual.Nullable;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class MultiJoinUtil {
    public static Map<Integer, List<ConditionAttributeRef>> createJoinAttributeMap(
            List<RelNode> joinInputs, List<? extends @Nullable RexNode> joinConditions) {
        final Map<Integer, List<ConditionAttributeRef>> joinAttributeMap = new HashMap<>();
        final List<Integer> inputFieldCounts =
                joinInputs.stream()
                        .map(input -> input.getRowType().getFieldCount())
                        .collect(Collectors.toList());
        final List<Integer> inputOffsets = inputOffsets(inputFieldCounts);

        for (int i = 1; i < joinConditions.size(); i++) {
            // A step without equi-join keys must still participate in the common key check.
            final List<ConditionAttributeRef> keys = new ArrayList<>();
            joinAttributeMap.put(i, keys);
            final BitSet rightFields = new BitSet();
            for (final RexNode conjunct : RelOptUtil.conjunctions(joinConditions.get(i))) {
                final ConditionAttributeRef key =
                        extractJoinKey(conjunct, i, inputOffsets, inputFieldCounts);
                // Each lookup field needs only one binding. The full ON condition checks the rest.
                if (key == null || rightFields.get(key.rightFieldIndex)) {
                    continue;
                }
                rightFields.set(key.rightFieldIndex);
                keys.add(key);
                if (key.leftInputId == 0) {
                    joinAttributeMap
                            .computeIfAbsent(0, k -> new ArrayList<>())
                            .add(new ConditionAttributeRef(-1, -1, 0, key.leftFieldIndex));
                }
            }
        }
        return joinAttributeMap;
    }

    /**
     * Returns whether an input is stored under its upsert key, because it may update a record
     * without UPDATE_BEFORE or delete it by key. The planner only allows this if an upsert key
     * contains the common join key and, for all inputs but the first, the join key of the input.
     *
     * @param inputChangelogMode the changelog mode of the input
     * @param upsertKeys the upsert keys of the input that contain its common join key and join key
     */
    public static boolean isStoredByUpsertKey(
            final ChangelogMode inputChangelogMode, final List<int[]> upsertKeys) {
        final boolean isUpsert =
                inputChangelogMode.contains(RowKind.UPDATE_AFTER)
                        && !inputChangelogMode.contains(RowKind.UPDATE_BEFORE);
        return (isUpsert || inputChangelogMode.keyOnlyDeletes()) && !upsertKeys.isEmpty();
    }

    /**
     * Returns, for each input, the indices of the fields that the join conditions read and that are
     * not part of every key of the input. Two versions of a record have the same key, so if they
     * agree on these fields, they match the same rows.
     *
     * @param inputRowTypes the row types of all inputs
     * @param joinConditions the join condition of each input, over the fields of all inputs up to
     *     and including it
     * @param inputKeys the keys of each input
     */
    public static int[][] createNonKeyConditionFields(
            final List<RowType> inputRowTypes,
            final List<? extends @Nullable RexNode> joinConditions,
            final List<List<int[]>> inputKeys) {
        final List<Integer> inputFieldCounts =
                inputRowTypes.stream().map(RowType::getFieldCount).collect(Collectors.toList());
        final List<Integer> inputOffsets = inputOffsets(inputFieldCounts);

        final List<Set<Integer>> conditionFields = new ArrayList<>();
        for (int i = 0; i < inputRowTypes.size(); i++) {
            conditionFields.add(new TreeSet<>());
        }
        for (final RexNode condition : joinConditions) {
            if (condition == null) {
                continue;
            }
            for (final int index : RelOptUtil.InputFinder.bits(condition)) {
                final InputRef ref = findInputRef(index, inputOffsets, inputFieldCounts);
                if (ref != null) {
                    conditionFields.get(ref.inputIndex).add(ref.attributeIndex);
                }
            }
        }
        for (int i = 0; i < inputRowTypes.size(); i++) {
            final List<int[]> keys = inputKeys.get(i);
            if (keys.isEmpty()) {
                continue;
            }
            final Set<Integer> fieldsOfEveryKey = toSet(keys.get(0));
            keys.forEach(key -> fieldsOfEveryKey.retainAll(toSet(key)));
            conditionFields.get(i).removeAll(fieldsOfEveryKey);
        }
        return conditionFields.stream()
                .map(fields -> fields.stream().mapToInt(Integer::intValue).toArray())
                .toArray(int[][]::new);
    }

    private static List<Integer> inputOffsets(final List<Integer> inputFieldCounts) {
        final List<Integer> inputOffsets = new ArrayList<>();
        int currentOffset = 0;
        for (final Integer count : inputFieldCounts) {
            inputOffsets.add(currentOffset);
            currentOffset += count;
        }
        return inputOffsets;
    }

    private static Set<Integer> toSet(final int[] fields) {
        return IntStream.of(fields).boxed().collect(Collectors.toSet());
    }

    private static @Nullable ConditionAttributeRef extractJoinKey(
            final RexNode condition,
            final int inputIndex,
            final List<Integer> inputOffsets,
            final List<Integer> inputFieldCounts) {
        if (!(condition instanceof RexCall) || condition.getKind() != SqlKind.EQUALS) {
            return null;
        }

        final List<RexNode> operands = ((RexCall) condition).getOperands();
        if (operands.size() != 2
                || !(operands.get(0) instanceof RexInputRef)
                || !(operands.get(1) instanceof RexInputRef)) {
            return null;
        }

        final int first = ((RexInputRef) operands.get(0)).getIndex();
        final int second = ((RexInputRef) operands.get(1)).getIndex();
        final InputRef left = findInputRef(Math.min(first, second), inputOffsets, inputFieldCounts);
        final InputRef right =
                findInputRef(Math.max(first, second), inputOffsets, inputFieldCounts);
        // An equality between earlier inputs must not restrict matches at an earlier join.
        if (left == null
                || right == null
                || left.inputIndex >= inputIndex
                || right.inputIndex != inputIndex) {
            return null;
        }
        return new ConditionAttributeRef(
                left.inputIndex, left.attributeIndex, inputIndex, right.attributeIndex);
    }

    private static @Nullable InputRef findInputRef(
            final int fieldIndex,
            final List<Integer> inputOffsets,
            final List<Integer> inputFieldCounts) {
        for (int i = 0; i < inputOffsets.size(); i++) {
            final int offset = inputOffsets.get(i);
            if (fieldIndex >= offset && fieldIndex < offset + inputFieldCounts.get(i)) {
                return new InputRef(i, fieldIndex - offset);
            }
        }
        return null;
    }

    private static final class InputRef {
        private final int inputIndex;
        private final int attributeIndex;

        private InputRef(final int inputIndex, final int attributeIndex) {
            this.inputIndex = inputIndex;
            this.attributeIndex = attributeIndex;
        }
    }
}
