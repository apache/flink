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

package org.apache.flink.table.runtime.operators.join.stream;

import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.util.RowDataUtil;
import org.apache.flink.table.data.utils.JoinedRowData;
import org.apache.flink.table.runtime.operators.join.JoinConditionWithNullFilters;
import org.apache.flink.table.runtime.operators.join.stream.AbstractStreamingJoinOperator.OuterRecord;
import org.apache.flink.table.runtime.operators.join.stream.state.JoinRecordStateView;
import org.apache.flink.table.runtime.operators.join.stream.state.OuterJoinRecordStateView;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Collector;

import javax.annotation.Nullable;

import java.util.Iterator;

import static org.apache.flink.table.runtime.operators.join.stream.AbstractStreamingJoinOperator.iterator;
import static org.apache.flink.table.runtime.operators.join.stream.AbstractStreamingJoinOperator.matches;

/**
 * The join logic of {@link StreamingJoinOperator}: joins a record of one input with the records
 * stored for the other input. The state views are passed with each record, so an operator decides
 * which state each input is stored in.
 *
 * <p>An accumulate record (+I or +U) is joined with the matching records of the other side and
 * stored. A retract record (-U or -D) is removed from the state, and the joined rows it produced
 * are retracted. A record of an outer side is joined with nulls while it has no match (null
 * padding). Each stored record of an outer side counts its matches (associations), so that its null
 * padding is retracted when it gains its first match and sent again when it loses its last one.
 *
 * <p>Joined rows keep the RowKind of the input record where the outer sides allow it, and are sent
 * as +I and -D otherwise, which is equivalent for this join. Sending -U and +U instead may need
 * some refactoring, see FLINK-17337 and {@code
 * FlinkChangelogModeInferenceProgram.SatisfyModifyKindSetTraitVisitor}.
 */
final class StreamingJoinLogic {

    private final JoinConditionWithNullFilters joinCondition;
    private final Collector<RowData> collector;
    private final JoinInputLookups lookups;

    // whether left side is outer side, e.g. left is outer but right is not when LEFT OUTER JOIN
    private final boolean leftIsOuter;
    // whether right side is outer side, e.g. right is outer but left is not when RIGHT OUTER JOIN
    private final boolean rightIsOuter;

    private final JoinedRowData outRow;
    private final RowData leftNullRow;
    private final RowData rightNullRow;

    /**
     * @param joinCondition the opened join condition, whose lifecycle stays with the operator
     * @param collector the collector of the joined rows
     * @param lookups the lookups of the stored records of the input a record comes from
     */
    StreamingJoinLogic(
            JoinConditionWithNullFilters joinCondition,
            Collector<RowData> collector,
            JoinInputLookups lookups,
            InternalTypeInfo<RowData> leftType,
            InternalTypeInfo<RowData> rightType,
            boolean leftIsOuter,
            boolean rightIsOuter) {
        this.joinCondition = joinCondition;
        this.collector = collector;
        this.lookups = lookups;
        this.leftIsOuter = leftIsOuter;
        this.rightIsOuter = rightIsOuter;
        this.outRow = new JoinedRowData();
        this.leftNullRow = new GenericRowData(leftType.toRowSize());
        this.rightNullRow = new GenericRowData(rightType.toRowSize());
    }

    /**
     * Joins an input record with the records stored for the other side, sends the joined rows and
     * the retractions of the rows it changes, and updates the state of both sides.
     *
     * @param input the input record
     * @param inputSideStateView the state of the input side
     * @param otherSideStateView the state of the other side
     * @param inputIsLeft whether the input side is the left side
     * @param pairedRecord the other record of a -U/+U pair in mini-batch mode, or null. Null
     *     padding changes that the pair cancels out are suppressed.
     */
    void processElement(
            RowData input,
            JoinRecordStateView inputSideStateView,
            JoinRecordStateView otherSideStateView,
            boolean inputIsLeft,
            @Nullable RowData pairedRecord)
            throws Exception {
        final RowKind inputRowKind = input.getRowKind();
        final boolean isAccumulateMsg = RowDataUtil.isAccumulateMsg(input);
        input.setRowKind(RowKind.INSERT); // erase RowKind for later state updating
        if (isAccumulateMsg) {
            accumulate(
                    input,
                    inputRowKind,
                    inputSideStateView,
                    otherSideStateView,
                    inputIsLeft,
                    pairedRecord);
        } else {
            retract(
                    input,
                    inputRowKind,
                    inputSideStateView,
                    otherSideStateView,
                    inputIsLeft,
                    pairedRecord);
        }
    }

    /**
     * Joins an accumulate record (+I or +U) with the matching records of the other side and stores
     * it.
     *
     * <p>A record whose join key can never match is null padded and not stored. If the record
     * replaces a stored record of an upsert input, the joined rows that only the replaced record
     * produced are retracted, and so is its null padding if the new record has a match.
     */
    private void accumulate(
            RowData record,
            RowKind recordKind,
            JoinRecordStateView inputSideStateView,
            JoinRecordStateView otherSideStateView,
            boolean inputIsLeft,
            @Nullable RowData pairedRecord)
            throws Exception {
        if (joinCondition.currentKeyCannotMatch()) {
            outputNullPaddingIfOuter(RowKind.INSERT, record, inputIsLeft);
            return;
        }
        final RowData replacedRecord =
                lookUpReplacedRecord(record, inputSideStateView, inputIsLeft, pairedRecord);
        final boolean replacedRecordHadNoMatches =
                replacedRecord != null
                        && lookups.hasNonEquiCondition()
                        && !retractLostMatches(
                                record, replacedRecord, otherSideStateView, inputIsLeft);
        if (!isOuter(inputIsLeft)) {
            inputSideStateView.addRecord(record);
        }
        final Iterator<OuterRecord> matches =
                iterator(record, inputIsLeft, otherSideStateView, joinCondition);
        if (!matches.hasNext()) {
            outputNullPaddingIfOuter(RowKind.INSERT, record, inputIsLeft);
            storeRecordIfOuter(record, 0, inputSideStateView, inputIsLeft);
            return;
        }
        if (replacedRecordHadNoMatches && isOuter(inputIsLeft)) {
            outputNullPadding(RowKind.DELETE, replacedRecord, inputIsLeft);
        }
        final int numOfAssociations =
                joinMatches(
                        record,
                        recordKind,
                        matches,
                        otherSideStateView,
                        inputIsLeft,
                        replacedRecord,
                        pairedRecord);
        storeRecordIfOuter(record, numOfAssociations, inputSideStateView, inputIsLeft);
    }

    /**
     * Removes a retract record (-U or -D) from the state and retracts the joined rows it produced,
     * as -D if the input side is outer and with the RowKind of the record otherwise. The retraction
     * of a mini-batch pair leaves the state to the accumulation of the pair. A DELETE whose record
     * is not stored is dropped, see {@link JoinInputLookups#dropsDeletesOfRecordsNotStored}.
     */
    private void retract(
            RowData record,
            RowKind recordKind,
            JoinRecordStateView inputSideStateView,
            JoinRecordStateView otherSideStateView,
            boolean inputIsLeft,
            @Nullable RowData pairedRecord)
            throws Exception {
        final RowData retractedRecord =
                lookUpRetractedRecord(
                        record, recordKind, inputSideStateView, inputIsLeft, pairedRecord);
        if (retractedRecord == null) {
            return;
        }
        if (pairedRecord == null) {
            inputSideStateView.retractRecord(retractedRecord);
        }
        final Iterator<OuterRecord> matches =
                iterator(retractedRecord, inputIsLeft, otherSideStateView, joinCondition);
        if (!matches.hasNext()) {
            outputNullPaddingIfOuter(RowKind.DELETE, retractedRecord, inputIsLeft);
            return;
        }
        final RowKind kind = isOuter(inputIsLeft) ? RowKind.DELETE : recordKind;
        while (matches.hasNext()) {
            retractMatch(
                    kind,
                    retractedRecord,
                    matches.next(),
                    otherSideStateView,
                    inputIsLeft,
                    pairedRecord);
        }
    }

    /**
     * Returns the stored record that an accumulate record replaces, or null. In a mini-batch pair,
     * the retraction already handled the old version.
     */
    private @Nullable RowData lookUpReplacedRecord(
            RowData record,
            JoinRecordStateView inputSideStateView,
            boolean inputIsLeft,
            @Nullable RowData pairedRecord)
            throws Exception {
        if (pairedRecord != null) {
            return null;
        }
        return lookups.replacedRecord(
                record, inputSideStateView, inputIsLeft, isOuter(!inputIsLeft));
    }

    /**
     * Returns the full record that a retract record retracts, or null if it is a DELETE that is
     * dropped because its record is not stored. A record whose join key can never match is never
     * stored, but its null padding may have been sent, so its retraction is used as it is. So is
     * the retraction of a mini-batch pair, which is never a DELETE that may be dropped.
     */
    private @Nullable RowData lookUpRetractedRecord(
            RowData record,
            RowKind recordKind,
            JoinRecordStateView inputSideStateView,
            boolean inputIsLeft,
            @Nullable RowData pairedRecord)
            throws Exception {
        if (joinCondition.currentKeyCannotMatch() || pairedRecord != null) {
            return record;
        }
        return lookups.retractedRecord(record, recordKind, inputSideStateView, inputIsLeft);
    }

    /**
     * Sends the joined rows of an accumulate record with its matches and returns the number of
     * matches. They are sent as +I if either side is outer, and with the RowKind of the record
     * otherwise.
     */
    private int joinMatches(
            RowData record,
            RowKind recordKind,
            Iterator<OuterRecord> matches,
            JoinRecordStateView otherSideStateView,
            boolean inputIsLeft,
            @Nullable RowData replacedRecord,
            @Nullable RowData pairedRecord)
            throws Exception {
        final boolean otherIsOuter = isOuter(!inputIsLeft);
        final RowKind kind = isOuter(inputIsLeft) || otherIsOuter ? RowKind.INSERT : recordKind;
        int numOfAssociations = 0;
        while (matches.hasNext()) {
            final OuterRecord match = matches.next();
            if (otherIsOuter) {
                gainMatch(match, otherSideStateView, inputIsLeft, replacedRecord, pairedRecord);
            }
            output(kind, record, match.record, inputIsLeft);
            numOfAssociations++;
        }
        return numOfAssociations;
    }

    /**
     * An outer record of the other side gains a match: its null padding is retracted if it had no
     * match, unless the paired record matches it, and its number of associations increases unless
     * the replaced record matched it.
     */
    private void gainMatch(
            OuterRecord other,
            JoinRecordStateView otherSideStateView,
            boolean inputIsLeft,
            @Nullable RowData replacedRecord,
            @Nullable RowData pairedRecord)
            throws Exception {
        if (other.numOfAssociations == 0
                && !pairCancelsNullPadding(pairedRecord, other.record, inputIsLeft)) {
            outputNullPadding(RowKind.DELETE, other.record, !inputIsLeft);
        }
        if (isNewMatch(other, replacedRecord, inputIsLeft)) {
            ((OuterJoinRecordStateView) otherSideStateView)
                    .updateNumOfAssociations(other.record, other.numOfAssociations + 1);
        }
    }

    /**
     * Retracts the joined row of a record with a match. An outer record of the other side loses the
     * match: it is null padded again if it was its last match, unless the paired record matches it.
     */
    private void retractMatch(
            RowKind kind,
            RowData record,
            OuterRecord other,
            JoinRecordStateView otherSideStateView,
            boolean inputIsLeft,
            @Nullable RowData pairedRecord)
            throws Exception {
        output(kind, record, other.record, inputIsLeft);
        if (!isOuter(!inputIsLeft)) {
            return;
        }
        if (other.numOfAssociations == 1
                && !pairCancelsNullPadding(pairedRecord, other.record, inputIsLeft)) {
            outputNullPadding(RowKind.INSERT, other.record, !inputIsLeft);
        }
        ((OuterJoinRecordStateView) otherSideStateView)
                .updateNumOfAssociations(other.record, other.numOfAssociations - 1);
    }

    /**
     * Stores an accumulate record of an outer input with its number of associations, once they are
     * counted. The record of an inner input is stored before the other side is scanned.
     */
    private void storeRecordIfOuter(
            RowData record,
            int numOfAssociations,
            JoinRecordStateView inputSideStateView,
            boolean inputIsLeft)
            throws Exception {
        if (isOuter(inputIsLeft)) {
            ((OuterJoinRecordStateView) inputSideStateView).addRecord(record, numOfAssociations);
        }
    }

    /**
     * Returns whether the other record gains a match, so that its number of associations increases.
     * It does not if the replaced record matched it already.
     */
    private boolean isNewMatch(
            OuterRecord other, @Nullable RowData replacedRecord, boolean inputIsLeft) {
        if (other.numOfAssociations == 0) {
            return true;
        }
        // with at most one record per join key, the existing match is the replaced record
        if (lookups.joinKeyContainsUniqueKey(inputIsLeft)) {
            return false;
        }
        return replacedRecord == null
                || !matches(joinCondition, replacedRecord, other.record, inputIsLeft);
    }

    /**
     * Retracts the joined rows that only the replaced record produced, i.e. with the rows of the
     * other side that it matched but the new record does not. Returns whether the replaced record
     * matched any row.
     */
    private boolean retractLostMatches(
            RowData record,
            RowData replacedRecord,
            JoinRecordStateView otherSideStateView,
            boolean inputIsLeft)
            throws Exception {
        final Iterator<OuterRecord> matchesOfReplacedRecord =
                iterator(replacedRecord, inputIsLeft, otherSideStateView, joinCondition);
        final boolean replacedRecordHadMatches = matchesOfReplacedRecord.hasNext();
        while (matchesOfReplacedRecord.hasNext()) {
            final OuterRecord other = matchesOfReplacedRecord.next();
            final boolean bothOldAndNewVersionsMatch =
                    matches(joinCondition, record, other.record, inputIsLeft);
            if (!bothOldAndNewVersionsMatch) {
                retractMatch(
                        RowKind.DELETE,
                        replacedRecord,
                        other,
                        otherSideStateView,
                        inputIsLeft,
                        null);
            }
        }
        return replacedRecordHadMatches;
    }

    /**
     * Returns whether the paired record of a -U/+U pair cancels out the null padding change of the
     * other record, which is the case if both records of the pair match it.
     */
    private boolean pairCancelsNullPadding(
            @Nullable RowData pairedRecord, RowData other, boolean inputIsLeft) {
        return pairedRecord != null
                && (!lookups.hasNonEquiCondition()
                        || matches(joinCondition, pairedRecord, other, inputIsLeft));
    }

    private boolean isOuter(boolean isLeft) {
        return isLeft ? leftIsOuter : rightIsOuter;
    }

    // -------------------------------------------------------------------------------------

    private void output(RowKind kind, RowData inputRow, RowData otherRow, boolean inputIsLeft) {
        outRow.setRowKind(kind);
        if (inputIsLeft) {
            outRow.replace(inputRow, otherRow);
        } else {
            outRow.replace(otherRow, inputRow);
        }
        collector.collect(outRow);
    }

    private void outputNullPaddingIfOuter(RowKind kind, RowData row, boolean isLeft) {
        if (isOuter(isLeft)) {
            outputNullPadding(kind, row, isLeft);
        }
    }

    private void outputNullPadding(RowKind kind, RowData row, boolean isLeft) {
        outRow.setRowKind(kind);
        if (isLeft) {
            outRow.replace(row, rightNullRow);
        } else {
            outRow.replace(leftNullRow, row);
        }
        collector.collect(outRow);
    }
}
