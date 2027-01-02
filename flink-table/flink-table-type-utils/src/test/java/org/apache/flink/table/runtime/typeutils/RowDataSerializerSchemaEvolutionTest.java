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

package org.apache.flink.table.runtime.typeutils;

import org.apache.flink.api.common.serialization.SerializerConfig;
import org.apache.flink.api.common.serialization.SerializerConfigImpl;
import org.apache.flink.api.common.typeutils.StateSchemaEvolvingSerializer;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.api.java.typeutils.runtime.DataOutputViewStream;
import org.apache.flink.api.java.typeutils.runtime.kryo.KryoSerializer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer.RowDataSerializerSnapshot;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RawType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.StructuredType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.InstantiationUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.Arrays;
import java.util.stream.IntStream;

import static org.apache.flink.api.common.serialization.SerializerConfigImpl.STATE_SCHEMA_EVOLUTION_ENABLED;
import static org.apache.flink.table.data.StringData.fromString;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the opt-in state schema evolution carried by {@link RowDataSerializer}: the two evolution
 * bits on the serializer, and the compatibility verdict plus {@code migrate} remap performed by
 * {@link RowDataSerializerSnapshot} once the state bit is set.
 *
 * <p>Complements {@link RowDataSerializerFieldNamesTest}, which covers the field-name metadata and
 * the V4 snapshot format that this evolution builds on, and {@link RowDataSerializerTest}, which
 * covers per-record serialization round trips.
 */
class RowDataSerializerSchemaEvolutionTest {

    // ------------------------------------------------------------------------
    //  Name-based evolution
    // ------------------------------------------------------------------------

    @Test
    void addedNullableFieldAtEndIsMigrated() throws IOException {
        RowDataSerializerSnapshot oldSnap =
                oldSnapshot(row(new String[] {"a", "b"}, new IntType(), VarCharType.STRING_TYPE));
        RowDataSerializerSnapshot newSnap =
                newSnapshot(
                        row(
                                new String[] {"a", "b", "c"},
                                new IntType(),
                                VarCharType.STRING_TYPE,
                                new IntType()));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isCompatibleAfterMigration())
                .isTrue();

        GenericRowData oldValue = GenericRowData.of(1, fromString("x"));
        oldValue.setRowKind(RowKind.UPDATE_AFTER);
        RowData migrated = newSnap.migrate(oldSnap, oldValue);

        assertThat(migrated.getArity()).isEqualTo(3);
        assertThat(migrated.getInt(0)).isEqualTo(1);
        assertThat(migrated.getString(1)).isEqualTo(fromString("x"));
        assertThat(migrated.isNullAt(2)).isTrue();
        assertThat(migrated.getRowKind()).isEqualTo(RowKind.UPDATE_AFTER);
    }

    @Test
    void addedNullableFieldInMiddleIsMigrated() throws IOException {
        RowDataSerializerSnapshot oldSnap =
                oldSnapshot(row(new String[] {"a", "c"}, new IntType(), new BigIntType()));
        RowDataSerializerSnapshot newSnap =
                newSnapshot(
                        row(
                                new String[] {"a", "b", "c"},
                                new IntType(),
                                new IntType(),
                                new BigIntType()));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isCompatibleAfterMigration())
                .isTrue();

        RowData migrated = newSnap.migrate(oldSnap, GenericRowData.of(1, 99L));

        assertThat(migrated.getInt(0)).isEqualTo(1);
        assertThat(migrated.isNullAt(1)).isTrue();
        assertThat(migrated.getLong(2)).isEqualTo(99L);
    }

    @Test
    void reorderedFieldsAreMigratedByName() throws IOException {
        RowDataSerializerSnapshot oldSnap =
                oldSnapshot(row(new String[] {"a", "b"}, new IntType(), new BigIntType()));
        RowDataSerializerSnapshot newSnap =
                newSnapshot(row(new String[] {"b", "a"}, new BigIntType(), new IntType()));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isCompatibleAfterMigration())
                .isTrue();

        RowData migrated = newSnap.migrate(oldSnap, GenericRowData.of(7, 42L));

        assertThat(migrated.getLong(0)).isEqualTo(42L);
        assertThat(migrated.getInt(1)).isEqualTo(7);
    }

    /**
     * The reorder that {@link #reorderedFieldsAreMigratedByName} cannot catch: with the same type
     * at every position the {@code LogicalType[]} arrays are equal, so only a name comparison
     * distinguishes this from an unchanged layout. Resolving it as needing no migration would leave
     * every value under its neighbour's name.
     */
    @Test
    void sameTypedReorderIsMigratedByName() throws IOException {
        RowDataSerializerSnapshot oldSnap =
                oldSnapshot(row(new String[] {"a", "b"}, new IntType(), new IntType()));
        RowDataSerializerSnapshot newSnap =
                newSnapshot(row(new String[] {"b", "a"}, new IntType(), new IntType()));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isCompatibleAfterMigration())
                .isTrue();

        RowData migrated = newSnap.migrate(oldSnap, GenericRowData.of(7, 42));

        assertThat(migrated.getInt(0)).isEqualTo(42);
        assertThat(migrated.getInt(1)).isEqualTo(7);
    }

    /** A rename among same-typed fields drops the old field, so it cannot be migrated. */
    @Test
    void sameTypedRenameIsIncompatible() throws IOException {
        RowDataSerializerSnapshot oldSnap = oldSnapshot(row(new String[] {"a"}, new IntType()));
        RowDataSerializerSnapshot newSnap = newSnapshot(row(new String[] {"x"}, new IntType()));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isIncompatible()).isTrue();
    }

    /**
     * With the option off, field names are not consulted at all: an identical positional layout
     * resolves exactly as it does without this feature, whatever the names did. Enabling or
     * disabling TTL on restore still turns that verdict into a migration and hands each value to
     * {@code migrate}, which must then leave it positional.
     */
    @Test
    void sameTypedReorderStaysPositionalWhenNotOptedIn() throws IOException {
        RowDataSerializerSnapshot oldSnap =
                oldSnapshot(row(new String[] {"a", "b"}, new IntType(), new IntType()));
        RowDataSerializerSnapshot unarmedNewSnap =
                unarmedSnapshot(row(new String[] {"b", "a"}, new IntType(), new IntType()));

        assertThat(unarmedNewSnap.resolveSchemaCompatibility(oldSnap).isCompatibleAsIs()).isTrue();

        RowData value = GenericRowData.of(7, 42);
        assertThat(unarmedNewSnap.migrate(oldSnap, value)).isSameAs(value);
    }

    /**
     * The rename counterpart: with the option off it resolves positionally, so the value must
     * survive the {@code migrate} a TTL toggle triggers instead of being dropped as a removed
     * field.
     */
    @Test
    void sameTypedRenameStaysPositionalWhenNotOptedIn() throws IOException {
        RowDataSerializerSnapshot oldSnap = oldSnapshot(row(new String[] {"a"}, new IntType()));
        RowDataSerializerSnapshot unarmedNewSnap =
                unarmedSnapshot(row(new String[] {"renamed"}, new IntType()));

        assertThat(unarmedNewSnap.resolveSchemaCompatibility(oldSnap).isCompatibleAsIs()).isTrue();

        RowData value = GenericRowData.of(7);
        assertThat(unarmedNewSnap.migrate(oldSnap, value)).isSameAs(value);
    }

    /**
     * A prior snapshot from before field names were persisted names nothing, so a reorder cannot be
     * detected there and identical types must keep meaning "no migration needed". Reporting a
     * migration instead would rewrite every entry of an unchanged state on the first restore after
     * a user opts in, which is the most common path this option will meet.
     */
    @Test
    void nameLessOldSnapshotWithUnchangedLayoutIsCompatibleAsIs() {
        RowDataSerializerSnapshot oldSnap = nameLessSnapshot(new IntType(), new BigIntType());
        RowDataSerializerSnapshot newSnap =
                newSnapshot(row(new String[] {"a", "b"}, new IntType(), new BigIntType()));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isCompatibleAsIs()).isTrue();
    }

    /**
     * The mirror case: a name-less new side against a named prior snapshot with identical types.
     * Opting in must never narrow a restore that succeeds with the option off.
     */
    @Test
    void nameLessNewSnapshotWithUnchangedLayoutIsCompatibleAsIs() throws IOException {
        RowDataSerializerSnapshot oldSnap =
                oldSnapshot(row(new String[] {"a", "b"}, new IntType(), new BigIntType()));
        RowDataSerializer nameLessArmed =
                (RowDataSerializer)
                        new RowDataSerializer(new IntType(), new BigIntType())
                                .withSchemaEvolutionAllowed()
                                .withStateSchemaEvolution();
        RowDataSerializerSnapshot newSnap =
                (RowDataSerializerSnapshot) nameLessArmed.snapshotConfiguration();

        assertThat(nameLessArmed.isStateSchemaEvolutionEnabled()).isTrue();
        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isCompatibleAsIs()).isTrue();
    }

    /**
     * An unchanged layout can still reach {@code migrate}, because a nested serializer may report
     * {@code compatibleAfterMigration} on its own. The remap must then reproduce the row exactly.
     */
    @Test
    void migrateReproducesAnUnchangedLayout() throws IOException {
        RowType rowType = row(new String[] {"a", "b"}, new IntType(), VarCharType.STRING_TYPE);

        RowData migrated =
                newSnapshot(rowType)
                        .migrate(oldSnapshot(rowType), GenericRowData.of(1, fromString("x")));

        assertThat(migrated.getArity()).isEqualTo(2);
        assertThat(migrated.getInt(0)).isEqualTo(1);
        assertThat(migrated.getString(1)).isEqualTo(fromString("x"));
    }

    @Test
    void addedNotNullFieldIsIncompatible() throws IOException {
        RowDataSerializerSnapshot oldSnap = oldSnapshot(row(new String[] {"a"}, new IntType()));
        RowDataSerializerSnapshot newSnap =
                newSnapshot(row(new String[] {"a", "b"}, new IntType(), new IntType(false)));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isIncompatible()).isTrue();
    }

    @Test
    void droppedFieldIsIncompatible() throws IOException {
        RowDataSerializerSnapshot oldSnap =
                oldSnapshot(row(new String[] {"a", "b"}, new IntType(), new BigIntType()));
        RowDataSerializerSnapshot newSnap = newSnapshot(row(new String[] {"a"}, new IntType()));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isIncompatible()).isTrue();
    }

    @Test
    void changedLeafTypeIsIncompatible() throws IOException {
        RowDataSerializerSnapshot oldSnap =
                oldSnapshot(row(new String[] {"a", "b"}, new IntType(), new IntType()));
        RowDataSerializerSnapshot newSnap =
                newSnapshot(row(new String[] {"a", "b"}, new IntType(), new BigIntType()));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isIncompatible()).isTrue();
    }

    @Test
    void evolvedNestedRowIsMigrated() throws IOException {
        RowType oldNested = row(new String[] {"x", "y"}, new IntType(), VarCharType.STRING_TYPE);
        RowType newNested =
                row(
                        new String[] {"x", "y", "z"},
                        new IntType(),
                        VarCharType.STRING_TYPE,
                        new IntType());
        RowType newType = row(new String[] {"id", "nested"}, new IntType(), newNested);

        RowDataSerializer stateSerializer =
                (RowDataSerializer)
                        StateSchemaEvolvingSerializer.armStateValueSerializer(optedIn(newType));

        // Nested field serializers are built by InternalSerializers inside the RowDataSerializer
        // constructor, so they never carry the opt-in bit. The state bit therefore has to be set on
        // them unconditionally down the ROW spine; re-checking the opt-in bit one level down would
        // leave the nested snapshot unarmed and short-circuit the whole row to incompatible.
        RowDataSerializer nestedSerializer =
                (RowDataSerializer) stateSerializer.fieldSerializers()[1];
        assertThat(nestedSerializer.isSchemaEvolutionAllowed()).isFalse();
        assertThat(nestedSerializer.isStateSchemaEvolutionEnabled()).isTrue();

        RowDataSerializerSnapshot newSnap =
                (RowDataSerializerSnapshot) stateSerializer.snapshotConfiguration();
        RowDataSerializerSnapshot oldSnap =
                oldSnapshot(row(new String[] {"id", "nested"}, new IntType(), oldNested));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isCompatibleAfterMigration())
                .isTrue();

        RowData migrated =
                newSnap.migrate(
                        oldSnap, GenericRowData.of(5, GenericRowData.of(8, fromString("hi"))));

        assertThat(migrated.getInt(0)).isEqualTo(5);
        RowData migratedNested = migrated.getRow(1, 3);
        assertThat(migratedNested.getInt(0)).isEqualTo(8);
        assertThat(migratedNested.getString(1)).isEqualTo(fromString("hi"));
        assertThat(migratedNested.isNullAt(2)).isTrue();
    }

    @Test
    void nestedRowNarrowedToNotNullIsIncompatible() throws IOException {
        RowType nested = row(new String[] {"a"}, new IntType());
        RowDataSerializerSnapshot oldSnap =
                oldSnapshot(row(new String[] {"id", "nested"}, new IntType(), nested));
        RowDataSerializerSnapshot newSnap =
                newSnapshot(row(new String[] {"id", "nested"}, new IntType(), nested.copy(false)));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isIncompatible()).isTrue();
    }

    @Test
    void nestedRowWidenedToNullableIsIncompatible() throws IOException {
        RowType nested = row(new String[] {"a"}, new IntType());
        RowDataSerializerSnapshot oldSnap =
                oldSnapshot(row(new String[] {"id", "nested"}, new IntType(), nested.copy(false)));
        RowDataSerializerSnapshot newSnap =
                newSnapshot(row(new String[] {"id", "nested"}, new IntType(), nested));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isIncompatible()).isTrue();
    }

    @Test
    void incompatibleNestedRowChangeIsIncompatible() throws IOException {
        RowDataSerializerSnapshot oldSnap =
                oldSnapshot(
                        row(
                                new String[] {"id", "nested"},
                                new IntType(),
                                row(new String[] {"a"}, new IntType())));
        RowDataSerializerSnapshot newSnap =
                newSnapshot(
                        row(
                                new String[] {"id", "nested"},
                                new IntType(),
                                row(new String[] {"a"}, new BigIntType())));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isIncompatible()).isTrue();
    }

    @Test
    void changedArrayElementRowIsIncompatible() throws IOException {
        RowType oldElement = row(new String[] {"a"}, new IntType());
        RowType newElement = row(new String[] {"a"}, new BigIntType());
        RowType newType = row(new String[] {"id", "arr"}, new IntType(), new ArrayType(newElement));

        // The recursion descends only into ROW-typed fields, so the ROW nested under the ARRAY is
        // never reached and the change has to be rejected by the leaf type-equality check instead.
        RowDataSerializer stateSerializer = armed(newType);
        ArrayDataSerializer arraySerializer =
                (ArrayDataSerializer) stateSerializer.fieldSerializers()[1];
        RowDataSerializer elementSerializer = (RowDataSerializer) arraySerializer.getEleSer();
        assertThat(elementSerializer.isStateSchemaEvolutionEnabled()).isFalse();

        RowDataSerializerSnapshot newSnap =
                (RowDataSerializerSnapshot) stateSerializer.snapshotConfiguration();
        RowDataSerializerSnapshot oldSnap =
                oldSnapshot(
                        row(new String[] {"id", "arr"}, new IntType(), new ArrayType(oldElement)));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isIncompatible()).isTrue();
    }

    // ------------------------------------------------------------------------
    //  Generated field names
    // ------------------------------------------------------------------------

    @ParameterizedTest
    @ValueSource(
            strings = {"EXPR$2", "$f12", "f2", "_c2", "_2", "w0$o2", "w0$o0_0", "p$_0", "p$f0"})
    void addedFieldWithGeneratedNameIsIncompatible(String generatedName) throws IOException {
        RowDataSerializerSnapshot oldSnap = oldSnapshot(intRow("id"));
        RowDataSerializerSnapshot newSnap = newSnapshot(intRow("id", generatedName));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isIncompatible()).isTrue();
    }

    /** Changing {@code ROW(a, b)} to {@code ROW(a, x, b)} only adds {@code EXPR$2} at the end. */
    @Test
    void nestedFieldWithGeneratedNameIsIncompatible() throws IOException {
        RowDataSerializerSnapshot oldSnap =
                oldSnapshot(row(new String[] {"r"}, intRow("EXPR$0", "EXPR$1")));
        RowDataSerializerSnapshot newSnap =
                newSnapshot(row(new String[] {"r"}, intRow("EXPR$0", "EXPR$1", "EXPR$2")));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isIncompatible()).isTrue();
    }

    @Test
    void nestedFieldWithGeneratedNameIsIncompatibleWithVersion3Snapshot() throws IOException {
        RowDataSerializerSnapshot oldSnap =
                version3Snapshot(row(new String[] {"r"}, intRow("EXPR$0", "EXPR$1")));
        RowDataSerializerSnapshot newSnap =
                newSnapshot(row(new String[] {"r"}, intRow("EXPR$0", "EXPR$1", "EXPR$2")));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isIncompatible()).isTrue();
    }

    /**
     * A join numbers a repeated column name, so one more input with that column shifts the numbers
     * after it. The state holds only the selected columns, so an earlier number or the plain name
     * may be missing. {@code col10} may be the second {@code col1}.
     */
    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            value = {
                "id,v | id,v,v0",
                "id,v0 | id,v0,v1",
                "id,v,v1 | id,v,v1,v2",
                "id,v,v9 | id,v,v9,v10",
                "id,col1 | id,col1,col10"
            })
    void addedFieldNumberedAsDuplicateIsIncompatible(String oldNames, String newNames)
            throws IOException {
        RowDataSerializerSnapshot oldSnap = oldSnapshot(intRow(oldNames.split(",")));
        RowDataSerializerSnapshot newSnap = newSnapshot(intRow(newNames.split(",")));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isIncompatible()).isTrue();
    }

    /**
     * An unchanged generated name does not block a named field, and neither a trailing number nor a
     * {@code $} alone makes a name generated. Without {@code v1}, {@code v2} does not continue the
     * numbering of {@code v}. Without {@code col} or {@code col0}, {@code col1} and {@code col2}
     * are the user's own numbering. The Table API names field {@code x1} of {@code p} {@code p$x1}.
     */
    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            value = {
                "id,EXPR$1 | id,city,EXPR$1 | 1,,2",
                "id,v | id,v2,v | 1,,2",
                "id,x | id,v,v0,x | 1,,,2",
                "id,col1,col2 | id,col1,col2,col3 | 1,2,3,",
                "id,v | id,p$x1,v | 1,,2"
            })
    void addedNamedFieldIsMigrated(String oldNames, String newNames, String migratedValues)
            throws IOException {
        RowDataSerializerSnapshot oldSnap = oldSnapshot(intRow(oldNames.split(",")));
        RowDataSerializerSnapshot newSnap = newSnapshot(intRow(newNames.split(",")));
        Object[] oldValues = IntStream.rangeClosed(1, oldNames.split(",").length).boxed().toArray();

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isCompatibleAfterMigration())
                .isTrue();
        assertThat(newSnap.migrate(oldSnap, GenericRowData.of(oldValues)))
                .isEqualTo(
                        GenericRowData.of(
                                Arrays.stream(migratedValues.split(",", -1))
                                        .map(v -> v.isEmpty() ? null : Integer.valueOf(v))
                                        .toArray()));
    }

    // ------------------------------------------------------------------------
    //  RAW leaves
    // ------------------------------------------------------------------------

    /**
     * The control for the cases below: the reorder surfaces only through the nested snapshot, which
     * an unchanged layout still reports as reconfigured.
     */
    @Test
    void reorderedKryoRegistrationsInUnchangedLayoutAreReconfigured() throws IOException {
        RawType<Object> oldRaw = kryoRaw(Integer.class, Long.class);
        RawType<Object> newRaw = kryoRaw(Long.class, Integer.class);
        // RawType equality ignores the registration order, so only the nested snapshot sees it.
        assertThat(newRaw).isEqualTo(oldRaw);

        assertThat(
                        newSnapshot(row(new String[] {"id", "r"}, new IntType(), newRaw))
                                .resolveSchemaCompatibility(
                                        oldSnapshot(
                                                row(
                                                        new String[] {"id", "r"},
                                                        new IntType(),
                                                        oldRaw)))
                                .isCompatibleWithReconfiguredSerializer())
                .isTrue();
    }

    /**
     * The remap copies a RAW payload's bytes, so a leaf whose serializer needs reconfiguring would
     * keep the old Kryo registration ids.
     */
    @Test
    void reconfiguredRawLeafIsIncompatibleWhenTheRowEvolves() throws IOException {
        RowDataSerializerSnapshot oldSnap =
                oldSnapshot(
                        row(
                                new String[] {"id", "r"},
                                new IntType(),
                                kryoRaw(Integer.class, Long.class)));
        RowDataSerializerSnapshot newSnap =
                newSnapshot(
                        row(
                                new String[] {"id", "r", "added"},
                                new IntType(),
                                kryoRaw(Long.class, Integer.class),
                                new IntType()));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isIncompatible()).isTrue();
    }

    /**
     * An unchanged nested row would resolve as reconfigured on its own, but under an evolving
     * parent it is remapped too, and its RAW payload is copied just the same.
     */
    @Test
    void reconfiguredRawLeafInUnchangedNestedRowIsIncompatible() throws IOException {
        RowDataSerializerSnapshot oldSnap =
                oldSnapshot(
                        row(
                                new String[] {"id", "nested"},
                                new IntType(),
                                row(new String[] {"r"}, kryoRaw(Integer.class, Long.class))));
        RowDataSerializerSnapshot newSnap =
                newSnapshot(
                        row(
                                new String[] {"id", "nested", "added"},
                                new IntType(),
                                row(new String[] {"r"}, kryoRaw(Long.class, Integer.class)),
                                new IntType()));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isIncompatible()).isTrue();
    }

    // ------------------------------------------------------------------------
    //  Opt-in semantics
    // ------------------------------------------------------------------------

    @Test
    void unarmedNewSnapshotIsIncompatible() throws IOException {
        RowType newType = row(new String[] {"a", "b"}, new IntType(), new IntType());
        RowDataSerializer notOptedIn =
                (RowDataSerializer) InternalTypeInfo.of(newType).createSerializer(config(false));
        RowDataSerializerSnapshot newSnap =
                (RowDataSerializerSnapshot)
                        notOptedIn.withStateSchemaEvolution().snapshotConfiguration();

        assertThat(
                        newSnap.resolveSchemaCompatibility(
                                        oldSnapshot(row(new String[] {"a"}, new IntType())))
                                .isIncompatible())
                .isTrue();
    }

    @Test
    void armedBitIsNotPersisted() throws IOException {
        RowType oldType = row(new String[] {"a"}, new IntType());
        RowType newType = row(new String[] {"a", "b"}, new IntType(), new IntType());

        assertThat(
                        newSnapshot(newType)
                                .resolveSchemaCompatibility(oldSnapshot(oldType))
                                .isCompatibleAfterMigration())
                .isTrue();

        RowDataSerializerSnapshot restored = roundTrip(armed(newType).snapshotConfiguration());

        assertThat(restored.resolveSchemaCompatibility(oldSnapshot(oldType)).isIncompatible())
                .isTrue();
    }

    @Test
    void withStateSchemaEvolutionIsIdentityWhenNotOptedIn() {
        RowDataSerializer serializer =
                InternalSerializers.create(
                        row(new String[] {"a", "b"}, new IntType(), new BigIntType()));

        assertThat(serializer.withStateSchemaEvolution()).isSameAs(serializer);
    }

    @Test
    void optingInDoesNotMutateTheCachedSerializer() {
        InternalTypeInfo<RowData> typeInfo =
                InternalTypeInfo.of(row(new String[] {"a", "b"}, new IntType(), new BigIntType()));
        RowDataSerializer cached = typeInfo.toRowSerializer();

        RowDataSerializer optedIn = (RowDataSerializer) typeInfo.createSerializer(config(true));

        assertThat(optedIn).isNotSameAs(cached);
        assertThat(optedIn.isSchemaEvolutionAllowed()).isTrue();
        assertThat(cached.isSchemaEvolutionAllowed()).isFalse();
        assertThat(typeInfo.createSerializer(config(false))).isSameAs(cached);
    }

    @Test
    void duplicateCarriesBothEvolutionBits() {
        RowType rowType = row(new String[] {"a", "b"}, new IntType(), new BigIntType());

        RowDataSerializer armedDuplicate = (RowDataSerializer) armed(rowType).duplicate();
        assertThat(armedDuplicate.isSchemaEvolutionAllowed()).isTrue();
        assertThat(armedDuplicate.isStateSchemaEvolutionEnabled()).isTrue();

        RowDataSerializer plainDuplicate =
                (RowDataSerializer) InternalSerializers.create(rowType).duplicate();
        assertThat(plainDuplicate.isSchemaEvolutionAllowed()).isFalse();
        assertThat(plainDuplicate.isStateSchemaEvolutionEnabled()).isFalse();
    }

    @Test
    void equalsAndHashCodeIgnoreEvolutionBits() {
        RowType rowType = row(new String[] {"a", "b"}, new IntType(), new BigIntType());
        RowDataSerializer plain = InternalSerializers.create(rowType);

        assertThat(armed(rowType)).isEqualTo(plain);
        assertThat(armed(rowType).hashCode()).isEqualTo(plain.hashCode());
    }

    // ------------------------------------------------------------------------
    //  Prior snapshot written without field names
    // ------------------------------------------------------------------------

    /**
     * With the same type at every position the insertion has the types of an append, so matching by
     * position would store the value of {@code b} under {@code new}.
     */
    @Test
    void insertedFieldIsIncompatibleWithNameLessOldSnapshot() {
        RowDataSerializerSnapshot oldSnap = nameLessSnapshot(new IntType(), new IntType());
        RowDataSerializerSnapshot newSnap =
                newSnapshot(
                        row(
                                new String[] {"a", "new", "b"},
                                new IntType(),
                                new IntType(),
                                new IntType()));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isIncompatible()).isTrue();
    }

    /**
     * The types suggest an append, but moving the first field to the end and adding a new one in
     * its place gives the same types.
     */
    @Test
    void appendedFieldIsIncompatibleWithNameLessOldSnapshot() {
        RowDataSerializerSnapshot oldSnap = nameLessSnapshot(new IntType(), new BigIntType());
        RowDataSerializerSnapshot newSnap =
                newSnapshot(
                        row(
                                new String[] {"a", "b", "c"},
                                new IntType(),
                                new BigIntType(),
                                new IntType()));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isIncompatible()).isTrue();
    }

    /** The second ROW cannot have been the first one, so it does not make the change ambiguous. */
    @Test
    void evolvedNestedRowIsMigratedFromVersion3Snapshot() throws IOException {
        LogicalType string = VarCharType.STRING_TYPE;
        String[] names = {"id", "profile", "device"};
        RowType device = row(new String[] {"model"}, string);
        RowDataSerializerSnapshot oldSnap =
                version3Snapshot(
                        row(
                                names,
                                new IntType(),
                                row(new String[] {"name", "country"}, string, string),
                                device));
        RowDataSerializerSnapshot newSnap =
                newSnapshot(
                        row(
                                names,
                                new IntType(),
                                row(
                                        new String[] {"country", "city", "name"},
                                        string,
                                        string,
                                        string),
                                device));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isCompatibleAfterMigration())
                .isTrue();

        RowData migrated =
                newSnap.migrate(
                        oldSnap,
                        GenericRowData.of(
                                7,
                                GenericRowData.of(fromString("Ann"), fromString("US")),
                                GenericRowData.of(fromString("m1"))));

        assertThat(migrated)
                .isEqualTo(
                        GenericRowData.of(
                                7,
                                GenericRowData.of(fromString("US"), null, fromString("Ann")),
                                GenericRowData.of(fromString("m1"))));
    }

    @Test
    void evolvedDeeplyNestedRowIsMigratedFromVersion3Snapshot() throws IOException {
        RowType oldInner = row(new String[] {"a", "b"}, new IntType(), new IntType());
        RowType newInner = row(new String[] {"b", "a"}, new IntType(), new IntType());
        RowDataSerializerSnapshot oldSnap =
                version3Snapshot(row(new String[] {"r"}, row(new String[] {"inner"}, oldInner)));
        RowDataSerializerSnapshot newSnap =
                newSnapshot(row(new String[] {"r"}, row(new String[] {"inner"}, newInner)));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isCompatibleAfterMigration())
                .isTrue();
        assertThat(
                        newSnap.migrate(
                                oldSnap,
                                GenericRowData.of(GenericRowData.of(GenericRowData.of(1, 2)))))
                .isEqualTo(GenericRowData.of(GenericRowData.of(GenericRowData.of(2, 1))));
    }

    /** The old side is a version 4 snapshot with no field names at any level. */
    @Test
    void reorderedNestedRowIsMigratedFromNameLessVersion4Snapshot() throws IOException {
        RowType oldNested = row(new String[] {"a", "b"}, new IntType(), new IntType());
        RowDataSerializerSnapshot oldSnap =
                roundTrip(
                        new RowDataSerializer(
                                        new LogicalType[] {oldNested},
                                        new TypeSerializer<?>[] {
                                            new RowDataSerializer(new IntType(), new IntType())
                                        })
                                .snapshotConfiguration());
        RowDataSerializerSnapshot newSnap =
                newSnapshot(
                        row(
                                new String[] {"r"},
                                row(new String[] {"b", "a"}, new IntType(), new IntType())));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isCompatibleAfterMigration())
                .isTrue();
        assertThat(newSnap.migrate(oldSnap, GenericRowData.of(GenericRowData.of(1, 2))))
                .isEqualTo(GenericRowData.of(GenericRowData.of(2, 1)));
    }

    @Test
    void renamedNestedFieldIsIncompatibleWithVersion3Snapshot() throws IOException {
        RowDataSerializerSnapshot oldSnap =
                version3Snapshot(row(new String[] {"r"}, row(new String[] {"a"}, new IntType())));
        RowDataSerializerSnapshot newSnap =
                newSnapshot(row(new String[] {"r"}, row(new String[] {"x"}, new IntType())));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isIncompatible()).isTrue();
    }

    @Test
    void nestedRowNarrowedToNotNullIsIncompatibleWithVersion3Snapshot() throws IOException {
        RowType nested = row(new String[] {"a"}, new IntType());
        RowDataSerializerSnapshot oldSnap = version3Snapshot(row(new String[] {"r"}, nested));
        RowDataSerializerSnapshot newSnap =
                newSnapshot(row(new String[] {"r"}, nested.copy(false)));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isIncompatible()).isTrue();
    }

    @Test
    void changedLeafNextToEvolvedRowIsIncompatibleWithVersion3Snapshot() throws IOException {
        String[] names = {"id", "r"};
        RowDataSerializerSnapshot oldSnap =
                version3Snapshot(row(names, new IntType(), row(new String[] {"a"}, new IntType())));
        RowDataSerializerSnapshot newSnap =
                newSnapshot(
                        row(
                                names,
                                new IntType(false),
                                row(new String[] {"a", "b"}, new IntType(), new IntType())));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isIncompatible()).isTrue();
    }

    /**
     * Without top-level names, {@code p} and {@code q} may have been swapped in the same change, so
     * accepting it could store the values of one under the other.
     */
    @Test
    void nestedRowThatFitsTwoFieldsIsIncompatibleWithVersion3Snapshot() throws IOException {
        RowType nested = row(new String[] {"a"}, new IntType());
        RowType evolved = row(new String[] {"a", "b"}, new IntType(), new IntType());
        String[] names = {"p", "q"};
        RowDataSerializerSnapshot oldSnap = version3Snapshot(row(names, nested, nested));

        assertThat(
                        newSnapshot(row(names, nested, evolved))
                                .resolveSchemaCompatibility(oldSnap)
                                .isIncompatible())
                .isTrue();
        assertThat(
                        newSnapshot(row(names, evolved, nested))
                                .resolveSchemaCompatibility(oldSnap)
                                .isIncompatible())
                .isTrue();
        assertThat(
                        newSnapshot(row(names, evolved, evolved))
                                .resolveSchemaCompatibility(oldSnap)
                                .isIncompatible())
                .isTrue();
    }

    /**
     * The old {@code p} may be the new {@code q}, whose added field has a generated name. Such a
     * name never lets a field migrate, but it does not rule out that the row moved either.
     */
    @Test
    void nestedRowThatFitsAnotherFieldByGeneratedNameIsIncompatibleWithVersion3Snapshot()
            throws IOException {
        String[] names = {"p", "q"};
        RowDataSerializerSnapshot oldSnap =
                version3Snapshot(row(names, intRow("a"), intRow("a", "f0")));
        RowDataSerializerSnapshot newSnap =
                newSnapshot(row(names, intRow("a", "city"), intRow("a", "f0")));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isIncompatible()).isTrue();
    }

    /** The RAW field keeps its type, so only its own snapshot shows that it changed. */
    @Test
    void reconfiguredRawLeafNextToEvolvedRowIsIncompatibleWithVersion3Snapshot()
            throws IOException {
        String[] names = {"raw", "r"};
        RowDataSerializerSnapshot oldSnap =
                version3Snapshot(
                        row(
                                names,
                                kryoRaw(Integer.class, Long.class),
                                row(new String[] {"a"}, new IntType())));
        RowDataSerializerSnapshot newSnap =
                newSnapshot(
                        row(
                                names,
                                kryoRaw(Long.class, Integer.class),
                                row(new String[] {"a", "b"}, new IntType(), new IntType())));

        assertThat(newSnap.resolveSchemaCompatibility(oldSnap).isIncompatible()).isTrue();
    }

    /**
     * Enabling or disabling TTL on restore migrates every value even though the layout is
     * unchanged, so the remap has to work without names to match by.
     */
    @Test
    void migrateReproducesAnUnchangedNameLessLayout() {
        RowDataSerializerSnapshot oldSnap = nameLessSnapshot(new IntType(), new IntType());
        RowDataSerializerSnapshot newSnap =
                newSnapshot(row(new String[] {"a", "b"}, new IntType(), new IntType()));

        RowData migrated = newSnap.migrate(oldSnap, GenericRowData.of(11, 22));

        assertThat(migrated).isEqualTo(GenericRowData.of(11, 22));
    }

    // ------------------------------------------------------------------------
    //  New serializer without field names
    // ------------------------------------------------------------------------

    @Test
    void nameLessNewSnapshotIsIncompatible() throws IOException {
        // A STRUCTURED_TYPE resolves to a RowDataSerializer built from field types only, so it can
        // be opted in and armed while still carrying no field names.
        StructuredType structuredType =
                StructuredType.newBuilder("org.apache.flink.table.NameLess")
                        .attributes(
                                Arrays.asList(
                                        new StructuredType.StructuredAttribute("a", new IntType()),
                                        new StructuredType.StructuredAttribute(
                                                "b", new BigIntType())))
                        .build();
        RowDataSerializer nameLess =
                (RowDataSerializer)
                        InternalTypeInfo.<RowData>of(structuredType).createSerializer(config(true));
        RowDataSerializer stateSerializer = (RowDataSerializer) nameLess.withStateSchemaEvolution();

        assertThat(stateSerializer.getFieldNames()).isNull();
        assertThat(stateSerializer.isStateSchemaEvolutionEnabled()).isTrue();

        RowDataSerializerSnapshot newSnap =
                (RowDataSerializerSnapshot) stateSerializer.snapshotConfiguration();

        assertThat(
                        newSnap.resolveSchemaCompatibility(
                                        oldSnapshot(row(new String[] {"a"}, new IntType())))
                                .isIncompatible())
                .isTrue();
    }

    // ------------------------------------------------------------------------

    private static RowType row(String[] names, LogicalType... types) {
        return RowType.of(types, names);
    }

    private static RowType intRow(String... names) {
        LogicalType[] types = new LogicalType[names.length];
        Arrays.fill(types, new IntType());
        return row(names, types);
    }

    private static SerializerConfig config(boolean schemaEvolutionEnabled) {
        Configuration configuration = new Configuration();
        configuration.set(STATE_SCHEMA_EVOLUTION_ENABLED, schemaEvolutionEnabled);
        return new SerializerConfigImpl(configuration);
    }

    /** A serializer the job opted in, but that is not yet a state's own value serializer. */
    private static RowDataSerializer optedIn(RowType rowType) {
        return (RowDataSerializer) InternalTypeInfo.of(rowType).createSerializer(config(true));
    }

    private static RowDataSerializer armed(RowType rowType) {
        return (RowDataSerializer) optedIn(rowType).withStateSchemaEvolution();
    }

    /**
     * The new side of a resolution. Kept in memory rather than round-tripped, because the state bit
     * is not part of the snapshot format and a round trip clears it.
     */
    private static RowDataSerializerSnapshot newSnapshot(RowType rowType) {
        return (RowDataSerializerSnapshot) armed(rowType).snapshotConfiguration();
    }

    /** The new side of a resolution with the option off. */
    private static RowDataSerializerSnapshot unarmedSnapshot(RowType rowType) {
        return (RowDataSerializerSnapshot)
                InternalSerializers.create(rowType).snapshotConfiguration();
    }

    /** The old side of a resolution, read back from bytes the way a restore produces it. */
    private static RowDataSerializerSnapshot oldSnapshot(RowType rowType) throws IOException {
        return roundTrip(InternalSerializers.create(rowType).snapshotConfiguration());
    }

    /** A prior snapshot from before field names were persisted. */
    private static RowDataSerializerSnapshot nameLessSnapshot(LogicalType... types) {
        return (RowDataSerializerSnapshot) new RowDataSerializer(types).snapshotConfiguration();
    }

    /** The old side as version 3 stored it, with no field names at any level. */
    private static RowDataSerializerSnapshot version3Snapshot(RowType rowType) throws IOException {
        DataOutputSerializer out = new DataOutputSerializer(256);
        writeVersion3Snapshot(out, rowType);
        return readSnapshot(out);
    }

    private static void writeVersion3Snapshot(DataOutputSerializer out, RowType rowType)
            throws IOException {
        out.writeUTF(RowDataSerializerSnapshot.class.getName());
        out.writeInt(3);
        out.writeInt(rowType.getFieldCount());
        DataOutputViewStream stream = new DataOutputViewStream(out);
        for (LogicalType type : rowType.getChildren()) {
            InstantiationUtil.serializeObject(stream, type);
        }
        // Magic number, version and length, as written by NestedSerializersSnapshotDelegate.
        out.writeInt(1333245);
        out.writeInt(1);
        out.writeInt(rowType.getFieldCount());
        for (LogicalType type : rowType.getChildren()) {
            if (type instanceof RowType) {
                writeVersion3Snapshot(out, (RowType) type);
            } else {
                TypeSerializerSnapshot.writeVersionedSnapshot(
                        out, InternalSerializers.create(type).snapshotConfiguration());
            }
        }
    }

    /** A RAW type whose Kryo serializer registers {@code registrationOrder} in that order. */
    private static RawType<Object> kryoRaw(Class<?>... registrationOrder) {
        SerializerConfigImpl serializerConfig = new SerializerConfigImpl();
        for (Class<?> registration : registrationOrder) {
            serializerConfig.registerKryoType(registration);
        }
        return new RawType<>(Object.class, new KryoSerializer<>(Object.class, serializerConfig));
    }

    private static RowDataSerializerSnapshot roundTrip(TypeSerializerSnapshot<RowData> snapshot)
            throws IOException {
        DataOutputSerializer out = new DataOutputSerializer(256);
        TypeSerializerSnapshot.writeVersionedSnapshot(out, snapshot);
        return readSnapshot(out);
    }

    private static RowDataSerializerSnapshot readSnapshot(DataOutputSerializer out)
            throws IOException {
        DataInputDeserializer in = new DataInputDeserializer(out.getCopyOfBuffer());
        return (RowDataSerializerSnapshot)
                TypeSerializerSnapshot.<RowData>readVersionedSnapshot(
                        in, RowDataSerializerSchemaEvolutionTest.class.getClassLoader());
    }
}
