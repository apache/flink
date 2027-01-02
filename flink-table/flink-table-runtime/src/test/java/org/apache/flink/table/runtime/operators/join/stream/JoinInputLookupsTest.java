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
import org.apache.flink.table.runtime.keyselector.RowDataKeySelector;
import org.apache.flink.table.runtime.operators.join.stream.utils.JoinInputSideSpec;
import org.apache.flink.table.runtime.util.RuntimeChangelogMode;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.table.utils.HandwrittenSelectorUtil;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Named.named;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/** Tests for when {@link JoinInputLookups} looks up the stored records of an input. */
class JoinInputLookupsTest {

    private static final RowDataKeySelector UNIQUE_KEY_SELECTOR =
            HandwrittenSelectorUtil.getRowDataSelector(
                    new int[] {0}, new LogicalType[] {new IntType(), VarCharType.STRING_TYPE});

    private static final JoinInputSideSpec NO_UNIQUE_KEY = JoinInputSideSpec.withoutUniqueKey();
    private static final JoinInputSideSpec UNIQUE_KEY =
            JoinInputSideSpec.withUniqueKey(
                    UNIQUE_KEY_SELECTOR.getProducedType(), UNIQUE_KEY_SELECTOR);
    private static final JoinInputSideSpec UNIQUE_KEY_CONTAINED_BY_JOIN_KEY =
            JoinInputSideSpec.withUniqueKeyContainedByJoinKey(
                    UNIQUE_KEY_SELECTOR.getProducedType(), UNIQUE_KEY_SELECTOR);

    private static final RuntimeChangelogMode INSERT_ONLY =
            RuntimeChangelogMode.serialize(ChangelogMode.insertOnly());
    private static final RuntimeChangelogMode RETRACT =
            RuntimeChangelogMode.serialize(ChangelogMode.all());
    private static final RuntimeChangelogMode UPSERT_WITH_KEY_ONLY_DELETES =
            RuntimeChangelogMode.serialize(ChangelogMode.upsert(true));
    private static final RuntimeChangelogMode UPSERT_WITH_FULL_DELETES =
            RuntimeChangelogMode.serialize(ChangelogMode.upsert(false));

    // ------------------------------------------------------------------------
    //  The record that an upsert replaces
    // ------------------------------------------------------------------------

    /** Without a unique key, an equal record is a second record and not an update. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("upsertChangelogModes")
    void testNoReplacedRecordWithoutUniqueKey(@Nullable RuntimeChangelogMode changelogMode) {
        final JoinInputLookups lookups = leftInputLookups(NO_UNIQUE_KEY, changelogMode, true);

        assertThat(lookups.needsReplacedRecord(true, true)).isFalse();
    }

    /** An input that retracts a record before updating it never replaces a stored record. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("nonUpsertChangelogModes")
    void testNoReplacedRecordWithoutUpserts(RuntimeChangelogMode changelogMode) {
        final JoinInputLookups lookups = leftInputLookups(UNIQUE_KEY, changelogMode, true);

        assertThat(lookups.needsReplacedRecord(true, true)).isFalse();
    }

    /** An outer other side counts matches, and would count the replaced record as a second one. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("upsertChangelogModes")
    void testReplacedRecordIfOtherSideIsOuter(@Nullable RuntimeChangelogMode changelogMode) {
        final JoinInputLookups lookups = leftInputLookups(UNIQUE_KEY, changelogMode, false);

        assertThat(lookups.needsReplacedRecord(true, true)).isTrue();
        assertThat(lookups.needsReplacedRecord(true, false)).isFalse();
    }

    /** With at most one record per join key, the count of the other side is right without it. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("upsertChangelogModes")
    void testNoReplacedRecordIfJoinKeyContainsUniqueKey(
            @Nullable RuntimeChangelogMode changelogMode) {
        final JoinInputLookups lookups =
                leftInputLookups(UNIQUE_KEY_CONTAINED_BY_JOIN_KEY, changelogMode, false);

        assertThat(lookups.needsReplacedRecord(true, true)).isFalse();
    }

    /** With a non-equi condition, the replaced record may match other records. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("upsertChangelogModes")
    void testReplacedRecordWithNonEquiCondition(@Nullable RuntimeChangelogMode changelogMode) {
        final JoinInputLookups lookups =
                leftInputLookups(UNIQUE_KEY_CONTAINED_BY_JOIN_KEY, changelogMode, true);

        assertThat(lookups.needsReplacedRecord(true, true)).isTrue();
        assertThat(lookups.needsReplacedRecord(true, false)).isTrue();
    }

    // ------------------------------------------------------------------------
    //  The full record of a DELETE
    // ------------------------------------------------------------------------

    /** A non-equi condition needs all fields, which a key-only DELETE does not contain. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("keyOnlyDeleteChangelogModes")
    void testStoredRecordOfKeyOnlyDeleteWithNonEquiCondition(
            @Nullable RuntimeChangelogMode changelogMode) {
        assertThat(
                        leftInputLookups(UNIQUE_KEY, changelogMode, true)
                                .needsStoredRecordOfDelete(true))
                .isTrue();
        assertThat(
                        leftInputLookups(UNIQUE_KEY, changelogMode, false)
                                .needsStoredRecordOfDelete(true))
                .isFalse();
    }

    /** Without a unique key, the state of an input cannot be looked up by the key of a DELETE. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("keyOnlyDeleteChangelogModes")
    void testNoStoredRecordOfDeleteWithoutUniqueKey(@Nullable RuntimeChangelogMode changelogMode) {
        final JoinInputLookups lookups = leftInputLookups(NO_UNIQUE_KEY, changelogMode, true);

        assertThat(lookups.needsStoredRecordOfDelete(true)).isFalse();
    }

    /** A DELETE that contains all fields is joined as it is. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("fullDeleteChangelogModes")
    void testNoStoredRecordOfFullDelete(RuntimeChangelogMode changelogMode) {
        final JoinInputLookups lookups = leftInputLookups(UNIQUE_KEY, changelogMode, true);

        assertThat(lookups.needsStoredRecordOfDelete(true)).isFalse();
    }

    // ------------------------------------------------------------------------
    //  A DELETE of a record that is not stored
    // ------------------------------------------------------------------------

    /**
     * An upsert input may delete a record that it never inserted or already deleted, so such a
     * DELETE is dropped. The stored record is looked up by the unique key, so an input without one
     * joins every DELETE.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("knownUpsertChangelogModes")
    void testDropsDeletesOfRecordsNotStoredOfUpsertInput(RuntimeChangelogMode changelogMode) {
        assertThat(
                        leftInputLookups(UNIQUE_KEY, changelogMode, false)
                                .dropsDeletesOfRecordsNotStored(true))
                .isTrue();
        assertThat(
                        leftInputLookups(UNIQUE_KEY_CONTAINED_BY_JOIN_KEY, changelogMode, false)
                                .dropsDeletesOfRecordsNotStored(true))
                .isTrue();
        assertThat(
                        leftInputLookups(NO_UNIQUE_KEY, changelogMode, false)
                                .dropsDeletesOfRecordsNotStored(true))
                .isFalse();
    }

    /**
     * For an input that retracts a record before updating it, a deleted record that is not stored
     * expired, and so may have one of a plan compiled before Flink 2.4, whose input may be upsert.
     * Their DELETEs are joined.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("notKnownUpsertChangelogModes")
    void testJoinsDeletesOfRecordsNotStoredOfOtherInputs(
            @Nullable RuntimeChangelogMode changelogMode) {
        final JoinInputLookups lookups = leftInputLookups(UNIQUE_KEY, changelogMode, true);

        assertThat(lookups.dropsDeletesOfRecordsNotStored(true)).isFalse();
    }

    // ------------------------------------------------------------------------
    //  Left and right inputs
    // ------------------------------------------------------------------------

    @ParameterizedTest(name = "input is left: {0}")
    @ValueSource(booleans = {true, false})
    void testEachSideUsesItsOwnInputSideSpec(boolean inputIsLeft) {
        final JoinInputLookups lookups =
                new JoinInputLookups(
                        inputIsLeft ? UNIQUE_KEY : NO_UNIQUE_KEY,
                        inputIsLeft ? NO_UNIQUE_KEY : UNIQUE_KEY,
                        UPSERT_WITH_KEY_ONLY_DELETES,
                        UPSERT_WITH_KEY_ONLY_DELETES,
                        true);

        assertNeedsLookupsOnlyForInput(lookups, inputIsLeft);
    }

    @ParameterizedTest(name = "input is left: {0}")
    @ValueSource(booleans = {true, false})
    void testEachSideUsesItsOwnChangelogMode(boolean inputIsLeft) {
        final JoinInputLookups lookups =
                new JoinInputLookups(
                        UNIQUE_KEY,
                        UNIQUE_KEY,
                        inputIsLeft ? UPSERT_WITH_KEY_ONLY_DELETES : RETRACT,
                        inputIsLeft ? RETRACT : UPSERT_WITH_KEY_ONLY_DELETES,
                        true);

        assertNeedsLookupsOnlyForInput(lookups, inputIsLeft);
    }

    private static void assertNeedsLookupsOnlyForInput(
            JoinInputLookups lookups, boolean inputIsLeft) {
        assertThat(lookups.needsReplacedRecord(inputIsLeft, false)).isTrue();
        assertThat(lookups.needsStoredRecordOfDelete(inputIsLeft)).isTrue();
        assertThat(lookups.dropsDeletesOfRecordsNotStored(inputIsLeft)).isTrue();
        assertThat(lookups.needsReplacedRecord(!inputIsLeft, false)).isFalse();
        assertThat(lookups.needsStoredRecordOfDelete(!inputIsLeft)).isFalse();
        assertThat(lookups.dropsDeletesOfRecordsNotStored(!inputIsLeft)).isFalse();
    }

    /** Returns lookups of the given left input, with a right input that never needs one. */
    private static JoinInputLookups leftInputLookups(
            JoinInputSideSpec leftInputSideSpec,
            @Nullable RuntimeChangelogMode leftInputChangelogMode,
            boolean hasNonEquiCondition) {
        return new JoinInputLookups(
                leftInputSideSpec,
                NO_UNIQUE_KEY,
                leftInputChangelogMode,
                INSERT_ONLY,
                hasNonEquiCondition);
    }

    /** Inputs that never update a record without retracting it first. */
    private static Stream<Arguments> nonUpsertChangelogModes() {
        return Stream.of(
                arguments(named("insert-only", INSERT_ONLY)), arguments(named("retract", RETRACT)));
    }

    /** Inputs that may update a record without retracting it first. */
    private static Stream<Arguments> upsertChangelogModes() {
        return Stream.of(
                arguments(named("upsert with key-only deletes", UPSERT_WITH_KEY_ONLY_DELETES)),
                arguments(named("upsert with full deletes", UPSERT_WITH_FULL_DELETES)),
                unknownChangelogMode());
    }

    /** Inputs that are known to update a record without retracting it first. */
    private static Stream<Arguments> knownUpsertChangelogModes() {
        return Stream.of(
                arguments(named("upsert with key-only deletes", UPSERT_WITH_KEY_ONLY_DELETES)),
                arguments(named("upsert with full deletes", UPSERT_WITH_FULL_DELETES)));
    }

    /** Inputs that are not known to update a record without retracting it first. */
    private static Stream<Arguments> notKnownUpsertChangelogModes() {
        return Stream.concat(nonUpsertChangelogModes(), Stream.of(unknownChangelogMode()));
    }

    /** Inputs whose DELETEs may contain only the unique key. */
    private static Stream<Arguments> keyOnlyDeleteChangelogModes() {
        return Stream.of(
                arguments(named("upsert with key-only deletes", UPSERT_WITH_KEY_ONLY_DELETES)),
                unknownChangelogMode());
    }

    /** Inputs whose DELETEs contain all fields. */
    private static Stream<Arguments> fullDeleteChangelogModes() {
        return Stream.of(
                arguments(named("insert-only", INSERT_ONLY)),
                arguments(named("retract", RETRACT)),
                arguments(named("upsert with full deletes", UPSERT_WITH_FULL_DELETES)));
    }

    /** Compiled plans before Flink 2.4 do not contain the changelog mode. */
    private static Arguments unknownChangelogMode() {
        return arguments(named("unknown", null));
    }
}
