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
import org.apache.flink.formats.avro.generated.Address;
import org.apache.flink.formats.avro.generated.SimpleRecord;
import org.apache.flink.formats.avro.typeutils.AvroSchemaConverter;
import org.apache.flink.formats.avro.utils.TestDataGenerator;
import org.apache.flink.table.api.DataTypes;

import org.apache.avro.AvroTypeException;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.GenericRecordBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Random;

import static org.apache.flink.formats.avro.utils.AvroTestUtils.writeRecord;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link RegistryAvroDeserializationSchema}. */
class RegistryAvroDeserializationSchemaTest {

    private static final Address address = TestDataGenerator.generateRandomAddress(new Random());

    @Test
    void testGenericRecordReadWithCompatibleSchema() throws IOException {
        RegistryAvroDeserializationSchema<GenericRecord> deserializer =
                new RegistryAvroDeserializationSchema<>(
                        GenericRecord.class,
                        SchemaBuilder.record("Address")
                                .fields()
                                .requiredString("street")
                                .requiredInt("num")
                                .optionalString("country")
                                .endRecord(),
                        () ->
                                new SchemaCoder() {
                                    @Override
                                    public Schema readSchema(InputStream in) {
                                        return Address.getClassSchema();
                                    }

                                    @Override
                                    public void writeSchema(Schema schema, OutputStream out)
                                            throws IOException {
                                        // do nothing
                                    }
                                });

        GenericRecord genericRecord =
                deserializer.deserialize(writeRecord(address, Address.getClassSchema()));
        assertThat(genericRecord.get("num")).isEqualTo(address.getNum());
        assertThat(genericRecord.get("street").toString()).isEqualTo(address.getStreet());
        assertThat(genericRecord.get("country")).isNull();
    }

    @ParameterizedTest
    @EnumSource(AvroEncoding.class)
    void testSpecificRecordReadMoreFieldsThanWereWritten(AvroEncoding encoding) throws IOException {
        Schema smallerUserSchema =
                new Schema.Parser()
                        .parse(
                                "{\"namespace\": \"org.apache.flink.formats.avro.generated\",\n"
                                        + " \"type\": \"record\",\n"
                                        + " \"name\": \"SimpleRecord\",\n"
                                        + " \"fields\": [\n"
                                        + "     {\"name\": \"name\", \"type\": \"string\"}"
                                        + " ]\n"
                                        + "}");
        RegistryAvroDeserializationSchema<SimpleRecord> deserializer =
                new RegistryAvroDeserializationSchema<>(
                        SimpleRecord.class,
                        null,
                        () ->
                                new SchemaCoder() {
                                    @Override
                                    public Schema readSchema(InputStream in) {
                                        return smallerUserSchema;
                                    }

                                    @Override
                                    public void writeSchema(Schema schema, OutputStream out)
                                            throws IOException {
                                        // Do nothing
                                    }
                                },
                        encoding);

        GenericData.Record smallUser =
                new GenericRecordBuilder(smallerUserSchema).set("name", "someName").build();

        SimpleRecord simpleRecord =
                deserializer.deserialize(writeRecord(smallUser, smallerUserSchema, encoding));

        assertThat(simpleRecord.getName().toString()).isEqualTo("someName");
        assertThat(simpleRecord.getOptionalField()).isNull();
    }

    @Test
    void testGenericRecordReadEnumAsString() throws IOException {
        final Schema color = SchemaBuilder.enumeration("Color").symbols("RED", "GREEN");
        final Schema writerSchema =
                SchemaBuilder.record("Event")
                        .fields()
                        .name("color")
                        .type(color)
                        .noDefault()
                        .requiredInt("id")
                        .endRecord();
        final Schema readerSchema =
                SchemaBuilder.record("Event")
                        .fields()
                        .requiredInt("id")
                        .optionalString("color")
                        .endRecord();
        final GenericRecord written =
                new GenericRecordBuilder(writerSchema)
                        .set("color", new GenericData.EnumSymbol(color, "GREEN"))
                        .set("id", 1)
                        .build();
        final byte[] message = writeRecord(written, writerSchema);

        // Avro's schema resolution does not promote an enum to a string
        assertThatThrownBy(
                        () ->
                                createDeserializer(readerSchema, writerSchema, false)
                                        .deserialize(message))
                .isInstanceOf(AvroTypeException.class)
                .hasMessageContaining("Found Color, expecting union");

        final GenericRecord read =
                createDeserializer(readerSchema, writerSchema, true).deserialize(message);
        assertThat(read.get(0)).isEqualTo(1);
        assertThat(read.get(1)).hasToString("GREEN");
    }

    @Test
    void testGenericRecordReadEnumAsStringWithFieldAlias() throws IOException {
        final Schema color = SchemaBuilder.enumeration("Color").symbols("RED", "GREEN");
        final Schema readerSchema =
                SchemaBuilder.record("Event")
                        .aliases("OldEvent")
                        .fields()
                        .requiredInt("id")
                        .name("color")
                        .aliases("colour")
                        .type()
                        .optional()
                        .stringType()
                        .endRecord();

        // aliases of fields apply to a writer record that the reader record names, by its name
        // or by an alias
        for (String writerName : new String[] {"Event", "OldEvent"}) {
            final Schema writerSchema =
                    SchemaBuilder.record(writerName)
                            .fields()
                            .name("colour")
                            .type(color)
                            .noDefault()
                            .requiredInt("id")
                            .endRecord();
            final GenericRecord written =
                    new GenericRecordBuilder(writerSchema)
                            .set("colour", new GenericData.EnumSymbol(color, "GREEN"))
                            .set("id", 1)
                            .build();

            final GenericRecord read =
                    createDeserializer(readerSchema, writerSchema, true)
                            .deserialize(writeRecord(written, writerSchema));
            assertThat(read.get(0)).isEqualTo(1);
            assertThat(read.get(1)).hasToString("GREEN");
        }
    }

    @Test
    void testGenericRecordReadEnumAsStringWithRecursiveWriterSchema() throws IOException {
        final Schema writerSchema =
                new Schema.Parser()
                        .parse(
                                "{\"type\": \"record\", \"name\": \"Node\", \"fields\": ["
                                        + "{\"name\": \"color\", \"type\": {\"type\": \"enum\","
                                        + " \"name\": \"Color\", \"symbols\": [\"RED\", \"GREEN\"]}},"
                                        + "{\"name\": \"next\", \"type\": [\"null\", \"Node\"]}]}");
        final Schema color = writerSchema.getField("color").schema();
        // a table cannot declare a recursive type, it declares the levels that it reads
        final Schema readerSchema =
                AvroSchemaConverter.convertToSchema(
                        DataTypes.ROW(
                                        DataTypes.FIELD("color", DataTypes.STRING()),
                                        DataTypes.FIELD(
                                                "next",
                                                DataTypes.ROW(
                                                        DataTypes.FIELD(
                                                                "color", DataTypes.STRING()))))
                                .notNull()
                                .getLogicalType());
        // RED -> GREEN -> RED
        GenericRecord written = null;
        for (String symbol : new String[] {"RED", "GREEN", "RED"}) {
            written =
                    new GenericRecordBuilder(writerSchema)
                            .set("color", new GenericData.EnumSymbol(color, symbol))
                            .set("next", written)
                            .build();
        }

        final GenericRecord read =
                createDeserializer(readerSchema, writerSchema, true)
                        .deserialize(writeRecord(written, writerSchema));
        assertThat(read.get(0)).hasToString("RED");
        assertThat(((GenericRecord) read.get(1)).get(0)).hasToString("GREEN");
    }

    private static RegistryAvroDeserializationSchema<GenericRecord> createDeserializer(
            Schema readerSchema, Schema writerSchema, boolean readEnumAsString) {
        return new RegistryAvroDeserializationSchema<>(
                GenericRecord.class,
                readerSchema,
                () ->
                        new SchemaCoder() {
                            @Override
                            public Schema readSchema(InputStream in) {
                                return writerSchema;
                            }

                            @Override
                            public void writeSchema(Schema schema, OutputStream out) {
                                // do nothing
                            }
                        },
                AvroEncoding.BINARY,
                readEnumAsString);
    }
}
