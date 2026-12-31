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

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.typeutils.CompositeTypeSerializerUtil;
import org.apache.flink.api.common.typeutils.NestedSerializersSnapshotDelegate;
import org.apache.flink.api.common.typeutils.StateSchemaEvolvingSerializer;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.TypeSerializerSchemaCompatibility;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.api.java.typeutils.runtime.DataInputViewStream;
import org.apache.flink.api.java.typeutils.runtime.DataOutputViewStream;
import org.apache.flink.core.memory.AbstractPagedInputView;
import org.apache.flink.core.memory.AbstractPagedOutputView;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.binary.NestedRowData;
import org.apache.flink.table.data.writer.BinaryRowWriter;
import org.apache.flink.table.data.writer.BinaryWriter;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.InstantiationUtil;
import org.apache.flink.util.Preconditions;

import javax.annotation.Nullable;

import java.io.IOException;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.IntStream;

/** Serializer for {@link RowData}. */
@Internal
public class RowDataSerializer extends AbstractRowDataSerializer<RowData>
        implements StateSchemaEvolvingSerializer<RowData> {
    private static final long serialVersionUID = 1L;

    private BinaryRowDataSerializer binarySerializer;
    private final LogicalType[] types;
    private final @Nullable String[] fieldNames;
    private final TypeSerializer[] fieldSerializers;
    private final RowData.FieldGetter[] fieldGetters;

    /** Whether the job configuration opted in to state schema evolution. */
    private final transient boolean schemaEvolutionAllowed;

    /**
     * Whether this serializer is the value serializer of a state whose backend migrates restored
     * values, and may therefore admit a backward-compatible schema change. This is the bit the
     * snapshot carries into a compatibility check.
     */
    private final transient boolean stateSchemaEvolutionEnabled;

    private transient BinaryRowData reuseRow;
    private transient BinaryRowWriter reuseWriter;

    public RowDataSerializer(RowType rowType) {
        this(
                rowType.getChildren().toArray(new LogicalType[0]),
                rowType.getChildren().stream()
                        .map(InternalSerializers::create)
                        .toArray(TypeSerializer[]::new),
                rowType.getFieldNames().toArray(new String[0]));
    }

    public RowDataSerializer(LogicalType... types) {
        this(
                types,
                Arrays.stream(types)
                        .map(InternalSerializers::create)
                        .toArray(TypeSerializer[]::new));
    }

    public RowDataSerializer(LogicalType[] types, TypeSerializer<?>[] fieldSerializers) {
        this(types, fieldSerializers, null);
    }

    private RowDataSerializer(
            LogicalType[] types,
            TypeSerializer<?>[] fieldSerializers,
            @Nullable String[] fieldNames) {
        this(types, fieldSerializers, fieldNames, false, false);
    }

    private RowDataSerializer(
            LogicalType[] types,
            TypeSerializer<?>[] fieldSerializers,
            @Nullable String[] fieldNames,
            boolean schemaEvolutionAllowed,
            boolean stateSchemaEvolutionEnabled) {
        this.types = types;
        this.fieldNames = fieldNames;
        this.fieldSerializers = fieldSerializers;
        this.schemaEvolutionAllowed = schemaEvolutionAllowed;
        this.stateSchemaEvolutionEnabled = stateSchemaEvolutionEnabled;
        this.binarySerializer = new BinaryRowDataSerializer(types.length);
        this.fieldGetters =
                IntStream.range(0, types.length)
                        .mapToObj(i -> RowData.createFieldGetter(types[i], i))
                        .toArray(RowData.FieldGetter[]::new);
    }

    @VisibleForTesting
    @Nullable
    String[] getFieldNames() {
        return fieldNames;
    }

    @VisibleForTesting
    TypeSerializer[] fieldSerializers() {
        return fieldSerializers;
    }

    @VisibleForTesting
    boolean isSchemaEvolutionAllowed() {
        return schemaEvolutionAllowed;
    }

    @Override
    public boolean isStateSchemaEvolutionEnabled() {
        return stateSchemaEvolutionEnabled;
    }

    /** Returns a copy that records the job configuration having opted in to schema evolution. */
    RowDataSerializer withSchemaEvolutionAllowed() {
        return new RowDataSerializer(
                types, fieldSerializers, fieldNames, true, stateSchemaEvolutionEnabled);
    }

    @Override
    public TypeSerializer<RowData> withStateSchemaEvolution() {
        return schemaEvolutionAllowed ? enableStateSchemaEvolution() : this;
    }

    /**
     * Returns a copy that admits a backward-compatible schema change, recursing down the nested
     * {@code ROW} spine.
     *
     * <p>The opt-in is checked once, by the caller, and never again below: nested field serializers
     * are built by {@link InternalSerializers} inside this class's constructor, so they never carry
     * the opt-in flag. Re-checking it one level down would silently no-op and short-circuit every
     * nested {@code ROW} evolution to incompatible, because an unarmed nested snapshot rejects the
     * change and that rejection propagates to the whole row.
     *
     * <p>The descent stops at anything that is not a {@code ROW}: the migration remap does not
     * reach inside an ARRAY, MAP, MULTISET, RAW or structured value, so an evolved one is rejected
     * by the leaf type-equality check instead. A structured type's serializer is a {@code
     * RowDataSerializer} too, but its type root is not {@code ROW}, so the guard excludes it.
     */
    private RowDataSerializer enableStateSchemaEvolution() {
        TypeSerializer<?>[] evolvingFieldSerializers = new TypeSerializer[fieldSerializers.length];
        for (int i = 0; i < fieldSerializers.length; i++) {
            evolvingFieldSerializers[i] =
                    types[i].getTypeRoot() == LogicalTypeRoot.ROW
                                    && fieldSerializers[i] instanceof RowDataSerializer
                            ? ((RowDataSerializer) fieldSerializers[i]).enableStateSchemaEvolution()
                            : fieldSerializers[i];
        }
        return new RowDataSerializer(
                types, evolvingFieldSerializers, fieldNames, schemaEvolutionAllowed, true);
    }

    @Override
    public TypeSerializer<RowData> duplicate() {
        TypeSerializer<?>[] duplicateFieldSerializers = new TypeSerializer[fieldSerializers.length];
        for (int i = 0; i < fieldSerializers.length; i++) {
            duplicateFieldSerializers[i] = fieldSerializers[i].duplicate();
        }
        // Both evolution flags travel with the copy: a state backend registers a duplicate of the
        // serializer, so a flag dropped here would never reach the snapshot.
        return new RowDataSerializer(
                types,
                duplicateFieldSerializers,
                fieldNames,
                schemaEvolutionAllowed,
                stateSchemaEvolutionEnabled);
    }

    @Override
    public RowData createInstance() {
        // default use binary row to deserializer
        return new BinaryRowData(types.length);
    }

    @Override
    public void serialize(RowData row, DataOutputView target) throws IOException {
        binarySerializer.serialize(toBinaryRow(row), target);
    }

    @Override
    public RowData deserialize(DataInputView source) throws IOException {
        return binarySerializer.deserialize(source);
    }

    @Override
    public RowData deserialize(RowData reuse, DataInputView source) throws IOException {
        if (reuse instanceof BinaryRowData) {
            return binarySerializer.deserialize((BinaryRowData) reuse, source);
        } else {
            return binarySerializer.deserialize(source);
        }
    }

    @Override
    public RowData copy(RowData from) {
        if (from.getArity() != types.length) {
            throw new IllegalArgumentException(
                    "Row arity: " + from.getArity() + ", but serializer arity: " + types.length);
        }
        if (from instanceof BinaryRowData) {
            return ((BinaryRowData) from).copy();
        } else if (from instanceof NestedRowData) {
            return ((NestedRowData) from).copy();
        } else {
            return copyRowData(from, new GenericRowData(from.getArity()));
        }
    }

    @Override
    public RowData copy(RowData from, RowData reuse) {
        if (from.getArity() != types.length || reuse.getArity() != types.length) {
            throw new IllegalArgumentException(
                    "Row arity: "
                            + from.getArity()
                            + ", reuse Row arity: "
                            + reuse.getArity()
                            + ", but serializer arity: "
                            + types.length);
        }
        if (from instanceof BinaryRowData) {
            return reuse instanceof BinaryRowData
                    ? ((BinaryRowData) from).copy((BinaryRowData) reuse)
                    : ((BinaryRowData) from).copy();
        } else if (from instanceof NestedRowData) {
            return reuse instanceof NestedRowData
                    ? ((NestedRowData) from).copy(reuse)
                    : ((NestedRowData) from).copy();
        } else {
            return copyRowData(from, reuse);
        }
    }

    @SuppressWarnings("unchecked")
    private RowData copyRowData(RowData from, RowData reuse) {
        GenericRowData ret;
        if (reuse instanceof GenericRowData) {
            ret = (GenericRowData) reuse;
        } else {
            ret = new GenericRowData(from.getArity());
        }
        ret.setRowKind(from.getRowKind());
        for (int i = 0; i < from.getArity(); i++) {
            if (!from.isNullAt(i)) {
                ret.setField(i, fieldSerializers[i].copy((fieldGetters[i].getFieldOrNull(from))));
            } else {
                ret.setField(i, null);
            }
        }
        return ret;
    }

    @Override
    public void copy(DataInputView source, DataOutputView target) throws IOException {
        binarySerializer.copy(source, target);
    }

    @Override
    public int getArity() {
        return types.length;
    }

    /** Convert {@link RowData} into {@link BinaryRowData}. TODO modify it to code gen. */
    @Override
    public BinaryRowData toBinaryRow(RowData row) {
        return toBinaryRow(row, false);
    }

    public BinaryRowData toBinaryRow(RowData row, boolean requiresDeepCopy) {
        if (row instanceof BinaryRowData) {
            return (BinaryRowData) row;
        }
        if (reuseRow == null || requiresDeepCopy) {
            reuseRow = new BinaryRowData(types.length);
            reuseWriter = new BinaryRowWriter(reuseRow);
        }
        reuseWriter.reset();
        reuseWriter.writeRowKind(row.getRowKind());
        for (int i = 0; i < types.length; i++) {
            if (row.isNullAt(i)) {
                reuseWriter.setNullAt(i);
            } else {
                BinaryWriter.write(
                        reuseWriter,
                        i,
                        fieldGetters[i].getFieldOrNull(row),
                        types[i],
                        fieldSerializers[i]);
            }
        }
        reuseWriter.complete();
        return reuseRow;
    }

    @Override
    public int serializeToPages(RowData row, AbstractPagedOutputView target) throws IOException {
        return binarySerializer.serializeToPages(toBinaryRow(row), target);
    }

    @Override
    public RowData deserializeFromPages(AbstractPagedInputView source) throws IOException {
        throw new UnsupportedOperationException("Not support!");
    }

    @Override
    public RowData deserializeFromPages(RowData reuse, AbstractPagedInputView source)
            throws IOException {
        throw new UnsupportedOperationException("Not support!");
    }

    @Override
    public RowData mapFromPages(RowData reuse, AbstractPagedInputView source) throws IOException {
        if (reuse instanceof BinaryRowData) {
            return binarySerializer.mapFromPages((BinaryRowData) reuse, source);
        } else {
            throw new UnsupportedOperationException("Not support!");
        }
    }

    @Override
    public void skipRecordFromPages(AbstractPagedInputView source) throws IOException {
        binarySerializer.skipRecordFromPages(source);
    }

    @Override
    public boolean equals(Object obj) {
        if (obj instanceof RowDataSerializer) {
            RowDataSerializer other = (RowDataSerializer) obj;
            return Arrays.equals(fieldSerializers, other.fieldSerializers);
        }

        return false;
    }

    @Override
    public int hashCode() {
        return Arrays.hashCode(fieldSerializers);
    }

    @Override
    public boolean isImmutableType() {
        return false;
    }

    @Override
    public int getLength() {
        return -1;
    }

    @Override
    public TypeSerializerSnapshot<RowData> snapshotConfiguration() {
        return new RowDataSerializerSnapshot(
                types, fieldSerializers, fieldNames, stateSchemaEvolutionEnabled);
    }

    /** {@link TypeSerializerSnapshot} for {@link BinaryRowDataSerializer}. */
    public static final class RowDataSerializerSnapshot implements TypeSerializerSnapshot<RowData> {
        private static final int CURRENT_VERSION = 4;

        /**
         * Names Flink derives from a position: {@code f0} (unnamed ROW fields), {@code _c0}
         * (unnamed Table API expressions), {@code _1} (unnamed PyFlink tuple fields), and planner
         * names such as {@code EXPR$0}, {@code $f0} or {@code w0$o0}. The Table API also joins the
         * names of a ROW and its field with {@code $}, so {@code p$f0} is positional but {@code
         * p$x1} is not.
         */
        private static final Pattern POSITIONAL_NAME =
                Pattern.compile("(.*\\$)?(f|_c?)\\d+|.*\\$(_|o|g_)?\\d+(_\\d+)*");

        private LogicalType[] types;
        private @Nullable String[] fieldNames;
        private NestedSerializersSnapshotDelegate nestedSerializersSnapshotDelegate;

        /**
         * Whether the serializer this snapshot was taken from admits a backward-compatible schema
         * change. It is deliberately not part of the snapshot format: a snapshot read back from
         * bytes describes stored state, not a running job's configuration, so it always resolves
         * with evolution off. It also gates {@link #migrate}, which passes values through unchanged
         * while it is off.
         */
        private boolean stateSchemaEvolutionEnabled;

        @SuppressWarnings("unused")
        public RowDataSerializerSnapshot() {
            // this constructor is used when restoring from a checkpoint/savepoint.
        }

        RowDataSerializerSnapshot(
                LogicalType[] types,
                TypeSerializer[] serializers,
                @Nullable String[] fieldNames,
                boolean stateSchemaEvolutionEnabled) {
            this.types = types;
            this.fieldNames = fieldNames;
            this.stateSchemaEvolutionEnabled = stateSchemaEvolutionEnabled;
            this.nestedSerializersSnapshotDelegate =
                    new NestedSerializersSnapshotDelegate(serializers);
        }

        @Override
        public int getCurrentVersion() {
            return CURRENT_VERSION;
        }

        @Override
        public void writeSnapshot(DataOutputView out) throws IOException {
            out.writeInt(types.length);
            DataOutputViewStream stream = new DataOutputViewStream(out);
            for (LogicalType previousType : types) {
                InstantiationUtil.serializeObject(stream, previousType);
            }
            nestedSerializersSnapshotDelegate.writeNestedSerializerSnapshots(out);
            // A false flag means no field names (null); the count is not stored because it always
            // equals the number of fields.
            out.writeBoolean(fieldNames != null);
            if (fieldNames != null) {
                for (String fieldName : fieldNames) {
                    out.writeUTF(fieldName);
                }
            }
        }

        @Override
        public void readSnapshot(int readVersion, DataInputView in, ClassLoader userCodeClassLoader)
                throws IOException {
            int length = in.readInt();
            DataInputViewStream stream = new DataInputViewStream(in);
            types = new LogicalType[length];
            for (int i = 0; i < length; i++) {
                try {
                    types[i] =
                            InstantiationUtil.deserializeObject(stream, userCodeClassLoader, true);
                } catch (ClassNotFoundException e) {
                    throw new IOException(e);
                }
            }
            this.nestedSerializersSnapshotDelegate =
                    NestedSerializersSnapshotDelegate.readNestedSerializerSnapshots(
                            in, userCodeClassLoader);
            if (readVersion >= 4 && in.readBoolean()) {
                fieldNames = new String[types.length];
                for (int i = 0; i < types.length; i++) {
                    fieldNames[i] = in.readUTF();
                }
            }
            restoreNestedFieldNames();
        }

        /**
         * A nested snapshot may have been stored without field names, but the type of a ROW field
         * still lists the names of that ROW's own fields. Every nested snapshot has already done
         * the same for its children, so this covers all levels.
         */
        private void restoreNestedFieldNames() {
            TypeSerializerSnapshot<?>[] nestedSnapshots =
                    nestedSerializersSnapshotDelegate.getNestedSerializerSnapshots();
            for (int i = 0; i < types.length; i++) {
                if (types[i] instanceof RowType
                        && nestedSnapshots[i] instanceof RowDataSerializerSnapshot) {
                    RowDataSerializerSnapshot nested =
                            (RowDataSerializerSnapshot) nestedSnapshots[i];
                    if (nested.fieldNames == null) {
                        nested.fieldNames =
                                ((RowType) types[i]).getFieldNames().toArray(new String[0]);
                    }
                }
            }
        }

        @Override
        public RowDataSerializer restoreSerializer() {
            return new RowDataSerializer(
                    types,
                    nestedSerializersSnapshotDelegate.getRestoredNestedSerializers(),
                    fieldNames);
        }

        @Override
        public TypeSerializerSchemaCompatibility<RowData> resolveSchemaCompatibility(
                TypeSerializerSnapshot<RowData> oldSerializerSnapshot) {
            if (!(oldSerializerSnapshot instanceof RowDataSerializerSnapshot)) {
                return TypeSerializerSchemaCompatibility.incompatible();
            }

            RowDataSerializerSnapshot oldRowDataSerializerSnapshot =
                    (RowDataSerializerSnapshot) oldSerializerSnapshot;
            // Identical layout: the nested composite path.
            if (hasSameLayoutAs(oldRowDataSerializerSnapshot)) {
                CompositeTypeSerializerUtil.IntermediateCompatibilityResult<RowData>
                        intermediateResult =
                                CompositeTypeSerializerUtil
                                        .constructIntermediateCompatibilityResult(
                                                nestedSerializersSnapshotDelegate
                                                        .getNestedSerializerSnapshots(),
                                                oldRowDataSerializerSnapshot
                                                        .nestedSerializersSnapshotDelegate
                                                        .getNestedSerializerSnapshots());

                if (intermediateResult.isCompatibleWithReconfiguredSerializer()) {
                    RowDataSerializer reconfiguredCompositeSerializer = restoreSerializer();
                    return TypeSerializerSchemaCompatibility.compatibleWithReconfiguredSerializer(
                            reconfiguredCompositeSerializer);
                }

                return intermediateResult.getFinalResult();
            }
            TypeSerializerSchemaCompatibility<RowData> evolution =
                    resolveEvolution(oldRowDataSerializerSnapshot);
            return !evolution.isIncompatible() && addsGeneratedName(oldRowDataSerializerSnapshot)
                    ? TypeSerializerSchemaCompatibility.incompatible()
                    : evolution;
        }

        private boolean hasSameLayoutAs(RowDataSerializerSnapshot oldSnapshot) {
            // A side that carries no names cannot disagree with anything: without names a reorder
            // is undetectable, so identical types keep meaning "compatible as is" there, exactly as
            // they do unarmed.
            boolean namesDisagree =
                    stateSchemaEvolutionEnabled
                            && fieldNames != null
                            && oldSnapshot.fieldNames != null
                            && !Arrays.equals(fieldNames, oldSnapshot.fieldNames);

            // Equal types at equal positions say nothing about which field is which, so an armed
            // resolution has to see the names agree as well before it can treat the layout as
            // unchanged -- otherwise a reorder or a rename among same-typed fields would need no
            // migration and leave every value sitting under a neighbour's name.
            return Arrays.equals(types, oldSnapshot.types) && !namesDisagree;
        }

        private TypeSerializerSchemaCompatibility<RowData> resolveEvolution(
                RowDataSerializerSnapshot oldSnapshot) {
            if (!stateSchemaEvolutionEnabled) {
                return TypeSerializerSchemaCompatibility.incompatible();
            }

            if (fieldNames == null) {
                return TypeSerializerSchemaCompatibility.incompatible();
            }

            return oldSnapshot.fieldNames == null
                    ? checkNestedRowEvolution(oldSnapshot)
                    : checkNameBasedEvolution(oldSnapshot);
        }

        /**
         * Resolves against an old snapshot that does not name its own fields, only those of its
         * nested ROWs. Types alone cannot tell an inserted field from an appended one, and a wrong
         * guess would silently store values under another field, so this row's own fields have to
         * keep their positions and only the contents of a nested ROW may change.
         */
        private TypeSerializerSchemaCompatibility<RowData> checkNestedRowEvolution(
                RowDataSerializerSnapshot oldSnapshot) {
            if (types.length != oldSnapshot.types.length) {
                return TypeSerializerSchemaCompatibility.incompatible();
            }

            TypeSerializerSnapshot<?>[] oldNested =
                    oldSnapshot.nestedSerializersSnapshotDelegate.getNestedSerializerSnapshots();
            TypeSerializerSnapshot<?>[] newNested =
                    nestedSerializersSnapshotDelegate.getNestedSerializerSnapshots();
            for (int oldPos = 0; oldPos < types.length; oldPos++) {
                if (types[oldPos].equals(oldSnapshot.types[oldPos])) {
                    continue;
                }
                // A changed ROW that also fits another position may have been moved there.
                for (int newPos = 0; newPos < types.length; newPos++) {
                    boolean fits =
                            bothRowWithSameNullability(oldSnapshot.types[oldPos], types[newPos])
                                    && canRemapField(newNested[newPos], oldNested[oldPos]);
                    if (fits != (newPos == oldPos)) {
                        return TypeSerializerSchemaCompatibility.incompatible();
                    }
                }
            }

            return canRemapAligned(newNested, oldSnapshot)
                    ? TypeSerializerSchemaCompatibility.compatibleAfterMigration()
                    : TypeSerializerSchemaCompatibility.incompatible();
        }

        private TypeSerializerSchemaCompatibility<RowData> checkNameBasedEvolution(
                RowDataSerializerSnapshot oldSnapshot) {
            int[] oldToNew = buildNameMapping(oldSnapshot.fieldNames, this.fieldNames);
            int[] newToOld = buildNameMapping(this.fieldNames, oldSnapshot.fieldNames);

            // (A) Every new-only field (no matching old field) must be nullable. Its name is
            //     checked in addsGeneratedName.
            for (int newPos = 0; newPos < newToOld.length; newPos++) {
                if (newToOld[newPos] == -1 && !types[newPos].isNullable()) {
                    return TypeSerializerSchemaCompatibility.incompatible();
                }
            }

            // (B) Every old field must survive with a compatible type, and nested snapshots are
            //     aligned old->new so nested ROW evolution can recurse. Leaf (non-ROW) fields
            //     require an exactly equal type; ROW fields defer to the nested recursion in (C).
            TypeSerializerSnapshot<?>[] newNested =
                    nestedSerializersSnapshotDelegate.getNestedSerializerSnapshots();
            TypeSerializerSnapshot<?>[] alignedNewNested =
                    new TypeSerializerSnapshot<?>[oldSnapshot.types.length];
            for (int oldPos = 0; oldPos < oldToNew.length; oldPos++) {
                int newPos = oldToNew[oldPos];
                if (newPos == -1) {
                    return TypeSerializerSchemaCompatibility.incompatible(); // field removed
                }
                LogicalType oldType = oldSnapshot.types[oldPos];
                LogicalType newType = types[newPos];
                if (!bothRowWithSameNullability(oldType, newType) && !oldType.equals(newType)) {
                    return TypeSerializerSchemaCompatibility.incompatible(); // leaf type changed
                }
                alignedNewNested[oldPos] = newNested[newPos];
            }

            // (C) Recurse into the aligned nested snapshot pairs.
            return canRemapAligned(alignedNewNested, oldSnapshot)
                    ? TypeSerializerSchemaCompatibility.compatibleAfterMigration()
                    : TypeSerializerSchemaCompatibility.incompatible();
        }

        /**
         * Whether {@code migrate} can carry every aligned field over. It rebuilds only the ROW
         * spine; every other value keeps the bytes its old serializer wrote and is copied verbatim,
         * so its new serializer has to read those bytes as they are. A reconfiguration or migration
         * below that spine would never be applied.
         */
        private static boolean canRemapAligned(
                TypeSerializerSnapshot<?>[] alignedNewNested,
                RowDataSerializerSnapshot oldSnapshot) {
            TypeSerializerSnapshot<?>[] oldNested =
                    oldSnapshot.nestedSerializersSnapshotDelegate.getNestedSerializerSnapshots();
            for (int i = 0; i < oldNested.length; i++) {
                if (!canRemapField(alignedNewNested[i], oldNested[i])) {
                    return false;
                }
            }
            return true;
        }

        private static boolean canRemapField(
                TypeSerializerSnapshot<?> newField, TypeSerializerSnapshot<?> oldField) {
            if (newField instanceof RowDataSerializerSnapshot
                    && oldField instanceof RowDataSerializerSnapshot) {
                return ((RowDataSerializerSnapshot) newField)
                        .canRemapFrom((RowDataSerializerSnapshot) oldField);
            }
            return CompositeTypeSerializerUtil.constructIntermediateCompatibilityResult(
                            new TypeSerializerSnapshot<?>[] {newField},
                            new TypeSerializerSnapshot<?>[] {oldField})
                    .isCompatibleAsIs();
        }

        /**
         * The nested-ROW counterpart of {@link #resolveSchemaCompatibility}. Its identical-layout
         * path may hand back a reconfigured serializer that a remapped parent never installs, so an
         * unchanged nested row goes through {@link #canRemapAligned} as well.
         */
        private boolean canRemapFrom(RowDataSerializerSnapshot oldSnapshot) {
            return hasSameLayoutAs(oldSnapshot)
                    ? canRemapAligned(
                            nestedSerializersSnapshotDelegate.getNestedSerializerSnapshots(),
                            oldSnapshot)
                    : !resolveEvolution(oldSnapshot).isIncompatible();
        }

        /**
         * Whether a field pair may skip the exact type check and have its contents compared by the
         * nested snapshot recursion instead.
         *
         * <p>That recursion compares the ROW's fields and never the ROW's own nullability, so the
         * nullability has to be settled here. Without it, narrowing a nullable ROW field to NOT
         * NULL is accepted and {@code migrate} then carries an existing null straight into the
         * non-null field. Requiring equality matches how a leaf field is treated, since {@link
         * LogicalType#equals} compares nullability too.
         */
        private static boolean bothRowWithSameNullability(
                LogicalType oldType, LogicalType newType) {
            return oldType.getTypeRoot() == LogicalTypeRoot.ROW
                    && newType.getTypeRoot() == LogicalTypeRoot.ROW
                    && oldType.isNullable() == newType.isNullable();
        }

        /**
         * Whether a field that exists only in the new row, at any level, has a generated name. Such
         * a name does not identify a field: changing {@code ROW(a, b)} to {@code ROW(a, x, b)} only
         * adds {@code EXPR$2} at the end, so matching by name would store {@code b} under {@code
         * x}.
         *
         * <p>This is separate from {@link #checkNameBasedEvolution} because {@link
         * #checkNestedRowEvolution} also uses that check to find out whether a ROW may have moved,
         * and a generated name does not rule that out.
         */
        private boolean addsGeneratedName(RowDataSerializerSnapshot oldSnapshot) {
            TypeSerializerSnapshot<?>[] oldNested =
                    oldSnapshot.nestedSerializersSnapshotDelegate.getNestedSerializerSnapshots();
            TypeSerializerSnapshot<?>[] newNested =
                    nestedSerializersSnapshotDelegate.getNestedSerializerSnapshots();
            int[] newToOld = buildPositionMapping(oldSnapshot.fieldNames, fieldNames, types.length);
            for (int newPos = 0; newPos < newToOld.length; newPos++) {
                int oldPos = newToOld[newPos];
                if (oldPos == -1) {
                    if (isGeneratedName(fieldNames[newPos], oldSnapshot.fieldNames)) {
                        return true;
                    }
                } else if (newNested[newPos] instanceof RowDataSerializerSnapshot
                        && ((RowDataSerializerSnapshot) newNested[newPos])
                                .addsGeneratedName((RowDataSerializerSnapshot) oldNested[oldPos])) {
                    return true;
                }
            }
            return false;
        }

        private static boolean isGeneratedName(String addedName, String[] oldNames) {
            if (POSITIONAL_NAME.matcher(addedName).matches()) {
                return true;
            }
            // The planner names repeated columns of a join v, v0, v1 and so on, and the state holds
            // those that are selected. An added name that continues such a numbering may belong to
            // an old column whose number has shifted. Numbers without v or v0 are taken as the
            // user's own, such as col1 and col2. Every split counts: col10 may be a second col1.
            List<String> old = Arrays.asList(oldNames);
            for (int split = addedName.length() - 1;
                    split > 0 && Character.isDigit(addedName.charAt(split));
                    split--) {
                String base = addedName.substring(0, split);
                String number = addedName.substring(split);
                if (number.length() > 1 && number.startsWith("0")) {
                    continue;
                }
                String previous =
                        number.equals("0")
                                ? base
                                : base + new BigInteger(number).subtract(BigInteger.ONE);
                if (old.contains(previous) && (old.contains(base) || old.contains(base + "0"))) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public RowData migrate(
                TypeSerializerSnapshot<RowData> oldSerializerSnapshot, RowData value) {
            // Not only an armed evolution migrates: a TTL toggle turns an unarmed compatibleAsIs
            // into compatibleAfterMigration too. That verdict matched fields by position, so a
            // name-based remap would null a renamed field or swap reordered ones.
            if (value == null || !stateSchemaEvolutionEnabled) {
                return value;
            }
            // Runs once per restored entry, so a mismatch would otherwise surface as a bare
            // ClassCastException from deep inside a migration loop.
            Preconditions.checkArgument(
                    oldSerializerSnapshot instanceof RowDataSerializerSnapshot,
                    "Cannot migrate RowData state from %s.",
                    oldSerializerSnapshot.getClass().getName());
            RowDataSerializerSnapshot oldSnapshot =
                    (RowDataSerializerSnapshot) oldSerializerSnapshot;
            return getNewRowData(value, oldSnapshot.restoreSerializer(), restoreSerializer());
        }

        // Remaps oldData into the new layout. Name-based when both serializers carry field names;
        // otherwise every field keeps its position. RowKind preserved; added fields and null
        // sources become null; nested ROW values are remapped recursively.
        private static GenericRowData getNewRowData(
                RowData oldData, RowDataSerializer oldSerializer, RowDataSerializer newSerializer) {
            GenericRowData newData = new GenericRowData(newSerializer.getArity());
            newData.setRowKind(oldData.getRowKind());
            int[] positions =
                    buildPositionMapping(
                            oldSerializer.getFieldNames(),
                            newSerializer.getFieldNames(),
                            newSerializer.getArity());
            for (int newPos = 0; newPos < newSerializer.getArity(); newPos++) {
                int oldPos = positions[newPos];
                if (oldPos != -1 && !oldData.isNullAt(oldPos)) {
                    Object fieldValue = oldSerializer.fieldGetters[oldPos].getFieldOrNull(oldData);
                    if (fieldValue instanceof RowData) {
                        fieldValue =
                                getNewRowData(
                                        (RowData) fieldValue,
                                        (RowDataSerializer) oldSerializer.fieldSerializers[oldPos],
                                        (RowDataSerializer) newSerializer.fieldSerializers[newPos]);
                    }
                    newData.setField(newPos, fieldValue);
                } else {
                    newData.setField(newPos, null);
                }
            }
            return newData;
        }

        // positions[newPos] = matching old position, or -1 for an added field.
        private static int[] buildPositionMapping(
                @Nullable String[] oldNames, @Nullable String[] newNames, int newArity) {
            if (oldNames != null && newNames != null) {
                // Already indexed by new position, one entry per new field.
                return buildNameMapping(newNames, oldNames);
            }
            // If either side has no names, only a row whose fields all kept their positions is
            // compatible, so both arities are equal. Such a row is remapped when a nested ROW
            // evolved, when enabling or disabling TTL on restore turns compatibleAsIs into a
            // migration, or when it is a structured type in an evolved row.
            return IntStream.range(0, newArity).toArray();
        }

        // mapping[i] = index in toNames of the field named fromNames[i], or -1 if absent.
        private static int[] buildNameMapping(String[] fromNames, String[] toNames) {
            Map<String, Integer> toIndex = new HashMap<>(toNames.length);
            for (int i = 0; i < toNames.length; i++) {
                toIndex.put(toNames[i], i);
            }
            int[] mapping = new int[fromNames.length];
            for (int i = 0; i < fromNames.length; i++) {
                mapping[i] = toIndex.getOrDefault(fromNames[i], -1);
            }
            return mapping;
        }

        /** Returns the logical types stored in this snapshot. */
        @Internal
        public LogicalType[] getTypes() {
            return types;
        }

        /**
         * Returns the field names stored in this snapshot, in the same order as {@link
         * #getTypes()}, or {@code null} if the originating serializer was built from a bare {@link
         * LogicalType} array or the snapshot predates field name tracking. A nested ROW of such an
         * older snapshot still has names, taken from its type.
         */
        @Internal
        @Nullable
        public String[] getFieldNames() {
            return fieldNames;
        }
    }
}
