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

import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.operators.join.stream.state.JoinRecordStateView;
import org.apache.flink.table.runtime.operators.join.stream.utils.JoinInputSideSpec;
import org.apache.flink.table.runtime.util.RuntimeChangelogMode;
import org.apache.flink.types.RowKind;

import javax.annotation.Nullable;

import java.io.Serializable;

/**
 * Decides when a streaming join looks up stored records of the input a record comes from, and looks
 * them up. These two lookups are the only reads of an input's own records: the record an upsert
 * replaces, and the full record of a DELETE that may contain only the unique key.
 */
final class JoinInputLookups implements Serializable {

    private static final long serialVersionUID = 1L;

    private final JoinInputSideSpec leftInputSideSpec;
    private final JoinInputSideSpec rightInputSideSpec;

    // whether the input may update a record without retracting it first (upsert), so that the
    // record it replaces has to be looked up in state
    private final boolean leftIsUpsertOrUnknown;
    private final boolean rightIsUpsertOrUnknown;
    // whether a DELETE of the input may contain only the unique key, so that the full record has
    // to be looked up in state to evaluate a non-equi condition
    private final boolean leftHasKeyOnlyDeletesOrUnknown;
    private final boolean rightHasKeyOnlyDeletesOrUnknown;
    // whether the join condition has a non-equi part, e.g. A JOIN B ON A.k = B.k AND A.v > B.v
    private final boolean hasNonEquiCondition;

    JoinInputLookups(
            JoinInputSideSpec leftInputSideSpec,
            JoinInputSideSpec rightInputSideSpec,
            @Nullable RuntimeChangelogMode leftInputChangelogMode,
            @Nullable RuntimeChangelogMode rightInputChangelogMode,
            boolean hasNonEquiCondition) {
        this.leftInputSideSpec = leftInputSideSpec;
        this.rightInputSideSpec = rightInputSideSpec;
        this.leftIsUpsertOrUnknown = isUpsertOrUnknown(leftInputChangelogMode);
        this.rightIsUpsertOrUnknown = isUpsertOrUnknown(rightInputChangelogMode);
        this.leftHasKeyOnlyDeletesOrUnknown = hasKeyOnlyDeletesOrUnknown(leftInputChangelogMode);
        this.rightHasKeyOnlyDeletesOrUnknown = hasKeyOnlyDeletesOrUnknown(rightInputChangelogMode);
        this.hasNonEquiCondition = hasNonEquiCondition;
    }

    /**
     * Returns the stored record that the given record replaces, or null if there is none. An upsert
     * input updates a record by sending only the new version, without retracting the old one.
     *
     * <p>The lookup only happens if it can change the result.
     */
    @Nullable
    RowData replacedRecord(
            RowData record, JoinRecordStateView stateView, boolean isLeft, boolean otherIsOuter)
            throws Exception {
        return needsReplacedRecord(isLeft, otherIsOuter) ? stateView.getRecord(record) : null;
    }

    /**
     * Returns whether looking up the record that an input record replaces can change the result.
     */
    boolean needsReplacedRecord(boolean isLeft, boolean otherIsOuter) {
        final boolean inputIsUpsertOrUnknown =
                isLeft ? leftIsUpsertOrUnknown : rightIsUpsertOrUnknown;
        // without a unique key, an equal record is a second record and not an update
        final boolean mayReplace = inputIsUpsertOrUnknown && hasUniqueKey(isLeft);
        // with at most one record per join key, the count of the other side is right without it
        final boolean mayCountTwice = otherIsOuter && !joinKeyContainsUniqueKey(isLeft);
        final boolean mayMatchDifferently = hasNonEquiCondition;
        return mayReplace && (mayCountTwice || mayMatchDifferently);
    }

    /**
     * Returns the full record to retract.
     *
     * <p>A DELETE may contain only the unique key, e.g. from an upsert source, but a non-equi
     * condition needs all fields. In that case, the stored record with the same unique key is
     * returned, or the given retraction if nothing is stored.
     */
    RowData retractedRecord(
            RowData retraction,
            RowKind retractionKind,
            JoinRecordStateView stateView,
            boolean isLeft)
            throws Exception {
        if (retractionKind != RowKind.DELETE || !needsStoredRecordOfDelete(isLeft)) {
            return retraction;
        }
        final RowData storedRecord = stateView.getRecord(retraction);
        return storedRecord != null ? storedRecord : retraction;
    }

    /**
     * Returns whether a DELETE of the input may contain only the unique key and the join needs the
     * full record, which is then looked up in state.
     */
    boolean needsStoredRecordOfDelete(boolean isLeft) {
        final boolean inputHasKeyOnlyDeletesOrUnknown =
                isLeft ? leftHasKeyOnlyDeletesOrUnknown : rightHasKeyOnlyDeletesOrUnknown;
        return inputHasKeyOnlyDeletesOrUnknown && hasUniqueKey(isLeft) && hasNonEquiCondition;
    }

    boolean joinKeyContainsUniqueKey(boolean isLeft) {
        return (isLeft ? leftInputSideSpec : rightInputSideSpec).joinKeyContainsUniqueKey();
    }

    boolean hasUniqueKey(boolean isLeft) {
        return (isLeft ? leftInputSideSpec : rightInputSideSpec).hasUniqueKey();
    }

    boolean hasNonEquiCondition() {
        return hasNonEquiCondition;
    }

    /** Returns whether the input may update a record without retracting it first. */
    private static boolean isUpsertOrUnknown(@Nullable RuntimeChangelogMode inputChangelogMode) {
        // compiled plans before Flink 2.4 do not contain the changelog mode, and handling
        // their inputs as upsert is always correct
        if (inputChangelogMode == null) {
            return true;
        }
        final ChangelogMode changelogMode = inputChangelogMode.deserialize();
        return changelogMode.contains(RowKind.UPDATE_AFTER)
                && !changelogMode.contains(RowKind.UPDATE_BEFORE);
    }

    /** Returns whether a DELETE of the input may contain only the unique key. */
    private static boolean hasKeyOnlyDeletesOrUnknown(
            @Nullable RuntimeChangelogMode inputChangelogMode) {
        // compiled plans before Flink 2.4 do not contain the changelog mode, and handling
        // their deletes as key-only is always correct
        return inputChangelogMode == null || inputChangelogMode.deserialize().keyOnlyDeletes();
    }
}
