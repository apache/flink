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

package org.apache.flink.formats.avro;

import org.apache.flink.formats.avro.AvroFormatOptions.AvroEncoding;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.JsonDecoder;
import org.apache.avro.specific.SpecificRecord;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Deserialization schema that deserializes from Avro format using {@link SchemaCoder}.
 *
 * @param <T> type of record it produces
 */
public class RegistryAvroDeserializationSchema<T> extends AvroDeserializationSchema<T> {

    private static final long serialVersionUID = -884738268437806062L;

    /** Provider for schema coder. Used for initializing in each task. */
    private final SchemaCoder.SchemaCoderProvider schemaCoderProvider;

    /** Coder used for reading schema from incoming stream. */
    private transient SchemaCoder schemaCoder;

    /** Whether a string of the reader schema can be read from an enum of the writer schema. */
    private final boolean readEnumAsString;

    /** Reader schemas with the enums of a writer schema applied, by writer schema. */
    private transient Map<Schema, Schema> enumResolvedReaders;

    /**
     * Creates Avro deserialization schema that reads schema from input stream using provided {@link
     * SchemaCoder}.
     *
     * @param recordClazz class to which deserialize. Should be either {@link SpecificRecord} or
     *     {@link GenericRecord}.
     * @param reader reader's Avro schema. Should be provided if recordClazz is {@link
     *     GenericRecord}
     * @param schemaCoderProvider schema provider that allows instantiation of {@link SchemaCoder}
     *     that will be used for schema reading
     */
    public RegistryAvroDeserializationSchema(
            Class<T> recordClazz,
            @Nullable Schema reader,
            SchemaCoder.SchemaCoderProvider schemaCoderProvider) {
        this(recordClazz, reader, schemaCoderProvider, AvroEncoding.BINARY);
    }

    /**
     * Creates Avro deserialization schema that reads schema from input stream using provided {@link
     * SchemaCoder}.
     *
     * @param recordClazz class to which deserialize. Should be either {@link SpecificRecord} or
     *     {@link GenericRecord}.
     * @param reader reader's Avro schema. Should be provided if recordClazz is {@link
     *     GenericRecord}
     * @param schemaCoderProvider schema provider that allows instantiation of {@link SchemaCoder}
     *     that will be used for schema reading
     * @param encoding Avro serialization approach to use. Required to identify the correct decoder
     *     class to use.
     */
    public RegistryAvroDeserializationSchema(
            Class<T> recordClazz,
            @Nullable Schema reader,
            SchemaCoder.SchemaCoderProvider schemaCoderProvider,
            AvroEncoding encoding) {
        this(recordClazz, reader, schemaCoderProvider, encoding, false);
    }

    /**
     * Creates Avro deserialization schema that reads schema from input stream using provided {@link
     * SchemaCoder}.
     *
     * @param recordClazz class to which deserialize. Should be either {@link SpecificRecord} or
     *     {@link GenericRecord}.
     * @param reader reader's Avro schema. Should be provided if recordClazz is {@link
     *     GenericRecord}
     * @param schemaCoderProvider schema provider that allows instantiation of {@link SchemaCoder}
     *     that will be used for schema reading
     * @param encoding Avro serialization approach to use. Required to identify the correct decoder
     *     class to use.
     * @param readEnumAsString whether a string of the reader schema can be read from an enum of the
     *     writer schema, which Avro's schema resolution does not allow. Meant for reader schemas
     *     that are derived from a table schema, where an enum can only be declared as a string.
     *     Only applicable if recordClazz is {@link GenericRecord}.
     */
    protected RegistryAvroDeserializationSchema(
            Class<T> recordClazz,
            @Nullable Schema reader,
            SchemaCoder.SchemaCoderProvider schemaCoderProvider,
            AvroEncoding encoding,
            boolean readEnumAsString) {
        super(recordClazz, reader, encoding);
        this.schemaCoderProvider = schemaCoderProvider;
        this.schemaCoder = schemaCoderProvider.get();
        this.readEnumAsString = readEnumAsString;
    }

    @Override
    public T deserialize(@Nullable byte[] message) throws IOException {
        if (message == null) {
            return null;
        }
        checkAvroInitialized();
        getInputStream().setBuffer(message);
        Schema writerSchema = schemaCoder.readSchema(getInputStream());
        Schema readerSchema = getReaderSchema();

        GenericDatumReader<T> datumReader = getDatumReader();

        datumReader.setSchema(writerSchema);
        datumReader.setExpected(
                readEnumAsString
                        ? enumResolvedReaders.computeIfAbsent(
                                writerSchema, writer -> resolveEnums(readerSchema, writer))
                        : readerSchema);

        if (getEncoding() == AvroEncoding.JSON) {
            ((JsonDecoder) getDecoder()).configure(getInputStream());
        }

        return datumReader.read(null, getDecoder());
    }

    @Override
    void checkAvroInitialized() throws IOException {
        super.checkAvroInitialized();
        if (schemaCoder == null) {
            this.schemaCoder = schemaCoderProvider.get();
        }
        if (enumResolvedReaders == null) {
            this.enumResolvedReaders = new HashMap<>();
        }
    }

    /**
     * Replaces the strings of the reader schema with the enum that the writer schema declares in
     * the same place, so that Avro reads them as enum symbols. Fields and their order are those of
     * the reader schema. Returns the reader schema itself if there is nothing to replace.
     */
    private static Schema resolveEnums(Schema reader, Schema writer) {
        if (reader.getType() == Schema.Type.UNION || writer.getType() == Schema.Type.UNION) {
            // only nullable types are resolved, a table schema cannot declare any other union
            final Schema readerType = nonNullType(reader);
            final Schema writerType = nonNullType(writer);
            if (readerType == null || writerType == null) {
                return reader;
            }
            final Schema resolved = resolveEnums(readerType, writerType);
            if (resolved == readerType) {
                return reader;
            }
            if (reader.getType() != Schema.Type.UNION) {
                return resolved;
            }
            return Schema.createUnion(
                    reader.getTypes().stream()
                            .map(type -> type == readerType ? resolved : type)
                            .collect(Collectors.toList()));
        }
        if (reader.getType() == Schema.Type.STRING && writer.getType() == Schema.Type.ENUM) {
            return writer;
        }
        if (reader.getType() != writer.getType()) {
            return reader;
        }
        switch (reader.getType()) {
            case ARRAY:
                final Schema element =
                        resolveEnums(reader.getElementType(), writer.getElementType());
                return element == reader.getElementType() ? reader : Schema.createArray(element);
            case MAP:
                final Schema value = resolveEnums(reader.getValueType(), writer.getValueType());
                return value == reader.getValueType() ? reader : Schema.createMap(value);
            case RECORD:
                final List<Schema.Field> fields = new ArrayList<>();
                boolean resolved = false;
                for (Schema.Field field : reader.getFields()) {
                    final Schema.Field writerField = writerField(reader, writer, field);
                    final Schema type =
                            writerField == null
                                    ? field.schema()
                                    : resolveEnums(field.schema(), writerField.schema());
                    resolved |= type != field.schema();
                    fields.add(new Schema.Field(field, type));
                }
                if (!resolved) {
                    return reader;
                }
                final Schema record =
                        Schema.createRecord(
                                reader.getName(),
                                reader.getDoc(),
                                reader.getNamespace(),
                                reader.isError(),
                                fields);
                reader.getObjectProps().forEach(record::addProp);
                reader.getAliases().forEach(record::addAlias);
                return record;
            default:
                return reader;
        }
    }

    /**
     * Returns the field of the writer record that Avro reads the field of the reader record from,
     * or null if there is none. That is the field of the same name, or a field that an alias of the
     * reader field names. Avro only applies the aliases of fields if the reader record names the
     * writer record, by its name or by an alias.
     */
    @Nullable
    private static Schema.Field writerField(Schema reader, Schema writer, Schema.Field field) {
        final Schema.Field sameName = writer.getField(field.name());
        if (sameName != null) {
            return sameName;
        }
        if (!reader.getFullName().equals(writer.getFullName())
                && !reader.getAliases().contains(writer.getFullName())) {
            return null;
        }
        for (String alias : field.aliases()) {
            final Schema.Field aliased = writer.getField(alias);
            if (aliased != null) {
                return aliased;
            }
        }
        return null;
    }

    /** Returns the type of a nullable schema, or null if the schema is any other union. */
    @Nullable
    private static Schema nonNullType(Schema schema) {
        if (schema.getType() != Schema.Type.UNION) {
            return schema;
        }
        final List<Schema> types =
                schema.getTypes().stream()
                        .filter(type -> type.getType() != Schema.Type.NULL)
                        .collect(Collectors.toList());
        return types.size() == 1 ? types.get(0) : null;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        if (!super.equals(o)) {
            return false;
        }
        RegistryAvroDeserializationSchema<?> that = (RegistryAvroDeserializationSchema<?>) o;
        return schemaCoderProvider.equals(that.schemaCoderProvider)
                && readEnumAsString == that.readEnumAsString;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), schemaCoderProvider, readEnumAsString);
    }
}
