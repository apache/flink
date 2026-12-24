/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.formats.avro.registry.confluent;

import org.apache.flink.formats.avro.AvroFormatOptions.AvroEncoding;
import org.apache.flink.formats.avro.AvroRowDataDeserializationSchema;
import org.apache.flink.formats.avro.AvroRowDataSerializationSchema;
import org.apache.flink.formats.avro.AvroToRowDataConverters;
import org.apache.flink.formats.avro.RegistryAvroDeserializationSchema;
import org.apache.flink.formats.avro.RegistryAvroSerializationSchema;
import org.apache.flink.formats.avro.RowDataToAvroConverters;
import org.apache.flink.formats.avro.generated.Address;
import org.apache.flink.formats.avro.typeutils.AvroSchemaConverter;
import org.apache.flink.formats.avro.utils.TestDataGenerator;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericMapData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;

import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Collections;
import java.util.Random;

import static org.apache.flink.formats.avro.utils.AvroTestUtils.writeRecord;
import static org.apache.flink.table.api.DataTypes.ARRAY;
import static org.apache.flink.table.api.DataTypes.FIELD;
import static org.apache.flink.table.api.DataTypes.MAP;
import static org.apache.flink.table.api.DataTypes.ROW;
import static org.apache.flink.table.api.DataTypes.STRING;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link AvroRowDataDeserializationSchema} and {@link AvroRowDataSerializationSchema} for
 * schema registry avro.
 */
class RegistryAvroRowDataSeDeSchemaTest {
    private static final Schema ADDRESS_SCHEMA = Address.getClassSchema();

    private static final Schema ADDRESS_SCHEMA_COMPATIBLE =
            new Schema.Parser()
                    .parse(
                            ""
                                    + "{\"namespace\": \"org.apache.flink.formats.avro.generated\",\n"
                                    + " \"type\": \"record\",\n"
                                    + " \"name\": \"Address\",\n"
                                    + " \"fields\": [\n"
                                    + "     {\"name\": \"num\", \"type\": \"int\"},\n"
                                    + "     {\"name\": \"street\", \"type\": \"string\"}\n"
                                    + "  ]\n"
                                    + "}");

    private static final Schema ENUM_SCHEMA =
            new Schema.Parser()
                    .parse(
                            ""
                                    + "{\"namespace\": \"org.example\",\n"
                                    + " \"type\": \"record\",\n"
                                    + " \"name\": \"MyRecord\",\n"
                                    + " \"fields\": [\n"
                                    + "     {\"name\": \"id\", \"type\": \"int\"},\n"
                                    + "     {\"name\": \"type\", \"type\": {\n"
                                    + "         \"type\": \"enum\",\n"
                                    + "         \"name\": \"MyEnumType\",\n"
                                    + "         \"symbols\": [\"TypeVal1\", \"TypeVal2\"]}},\n"
                                    + "     {\"name\": \"optional_type\",\n"
                                    + "      \"type\": [\"null\", \"MyEnumType\"]},\n"
                                    + "     {\"name\": \"types\", \"type\": {\n"
                                    + "         \"type\": \"array\",\n"
                                    + "         \"items\": \"MyEnumType\"}},\n"
                                    + "     {\"name\": \"type_by_name\", \"type\": {\n"
                                    + "         \"type\": \"map\",\n"
                                    + "         \"values\": \"MyEnumType\"}},\n"
                                    + "     {\"name\": \"nested\", \"type\": {\n"
                                    + "         \"type\": \"record\",\n"
                                    + "         \"name\": \"Nested\",\n"
                                    + "         \"fields\": [\n"
                                    + "             {\"name\": \"type\", \"type\": \"MyEnumType\"}]}}\n"
                                    + "  ]\n"
                                    + "}");

    private static final String SUBJECT = "address-value";

    private static SchemaRegistryClient client;

    private Address address;

    @BeforeAll
    static void beforeClass() {
        client = new MockSchemaRegistryClient();
    }

    @BeforeEach
    void before() {
        this.address = TestDataGenerator.generateRandomAddress(new Random());
    }

    @AfterEach
    void after() throws IOException, RestClientException {
        client.deleteSubject(SUBJECT);
    }

    @Test
    void testRowDataWriteReadWithFullSchema() throws Exception {
        testRowDataWriteReadWithSchema(ADDRESS_SCHEMA);
    }

    @Test
    void testRowDataWriteReadWithCompatibleSchema() throws Exception {
        testRowDataWriteReadWithSchema(ADDRESS_SCHEMA_COMPATIBLE);
        // Validates new schema has been registered.
        assertThat(client.getAllVersions(SUBJECT)).hasSize(1);
    }

    @Test
    void testRowDataWriteReadWithPreRegisteredSchema() throws Exception {
        client.register(SUBJECT, ADDRESS_SCHEMA);
        testRowDataWriteReadWithSchema(ADDRESS_SCHEMA);
        // Validates it does not produce new schema.
        assertThat(client.getAllVersions(SUBJECT)).hasSize(1);
    }

    @Test
    void testRowDataReadWithNonRegistryAvro() throws Exception {
        DataType dataType = AvroSchemaConverter.convertToDataType(ADDRESS_SCHEMA.toString());
        RowType rowType = (RowType) dataType.getLogicalType();

        AvroRowDataDeserializationSchema deserializer =
                getDeserializationSchema(rowType, ADDRESS_SCHEMA);

        deserializer.open(null);

        client.register(SUBJECT, ADDRESS_SCHEMA);
        byte[] oriBytes = writeRecord(address, ADDRESS_SCHEMA);
        assertThatThrownBy(() -> deserializer.deserialize(oriBytes))
                .isInstanceOf(IOException.class)
                .hasCause(new IOException("Unknown data format. Magic number does not match"));
    }

    @Test
    void testRowDataReadEnumAsString() throws Exception {
        // A table can only declare an enum as a string, in which case the reader schema that is
        // derived from the table has a string where the writer schema has an enum. The table
        // declares a subset of the written fields in a different order.
        final RowType rowType =
                (RowType)
                        ROW(
                                        FIELD("nested", ROW(FIELD("type", STRING()))),
                                        FIELD("type_by_name", MAP(STRING(), STRING())),
                                        FIELD("types", ARRAY(STRING())),
                                        FIELD("optional_type", STRING()),
                                        FIELD("type", STRING().notNull()))
                                .notNull()
                                .getLogicalType();
        final RowType writtenRowType =
                (RowType)
                        AvroSchemaConverter.convertToDataType(ENUM_SCHEMA.toString())
                                .getLogicalType();

        AvroRowDataSerializationSchema serializer =
                getSerializationSchema(writtenRowType, ENUM_SCHEMA);
        AvroRowDataDeserializationSchema deserializer =
                getDeserializationSchema(rowType, AvroSchemaConverter.convertToSchema(rowType));
        serializer.open(null);
        deserializer.open(null);

        final StringData typeVal1 = StringData.fromString("TypeVal1");
        final StringData typeVal2 = StringData.fromString("TypeVal2");
        final GenericRowData written =
                GenericRowData.of(
                        1,
                        typeVal1,
                        typeVal2,
                        new GenericArrayData(new Object[] {typeVal1, typeVal2}),
                        new GenericMapData(
                                Collections.singletonMap(StringData.fromString("name"), typeVal1)),
                        GenericRowData.of(typeVal2));

        RowData rowData = deserializer.deserialize(serializer.serialize(written));

        assertThat(rowData.getArity()).isEqualTo(5);
        assertThat(rowData.getRow(0, 1).getString(0)).isEqualTo(typeVal2);
        assertThat(rowData.getMap(1).valueArray().getString(0)).isEqualTo(typeVal1);
        assertThat(rowData.getArray(2).getString(0)).isEqualTo(typeVal1);
        assertThat(rowData.getArray(2).getString(1)).isEqualTo(typeVal2);
        assertThat(rowData.getString(3)).isEqualTo(typeVal2);
        assertThat(rowData.getString(4)).isEqualTo(typeVal1);
    }

    @Test
    void testRowDataReadEnumAsStringWithEvolvedSchema() throws Exception {
        // The enum is taken from the schema that a record was written with, so a symbol that is
        // added in a later version of the schema is read without changing the table.
        final RowType rowType =
                (RowType) ROW(FIELD("type", STRING().notNull())).notNull().getLogicalType();

        AvroRowDataSerializationSchema serializer =
                getSerializationSchema(rowType, createEnumSchema("TypeVal1"));
        AvroRowDataSerializationSchema evolvedSerializer =
                getSerializationSchema(rowType, createEnumSchema("TypeVal1", "TypeVal2"));
        AvroRowDataDeserializationSchema deserializer =
                getDeserializationSchema(rowType, AvroSchemaConverter.convertToSchema(rowType));
        serializer.open(null);
        evolvedSerializer.open(null);
        deserializer.open(null);

        final byte[] written =
                serializer.serialize(GenericRowData.of(StringData.fromString("TypeVal1")));
        final byte[] evolved =
                evolvedSerializer.serialize(GenericRowData.of(StringData.fromString("TypeVal2")));

        assertThat(deserializer.deserialize(written).getString(0)).hasToString("TypeVal1");
        assertThat(deserializer.deserialize(evolved).getString(0)).hasToString("TypeVal2");
        assertThat(deserializer.deserialize(written).getString(0)).hasToString("TypeVal1");
    }

    private void testRowDataWriteReadWithSchema(Schema schema) throws Exception {
        DataType dataType = AvroSchemaConverter.convertToDataType(schema.toString());
        RowType rowType = (RowType) dataType.getLogicalType();

        AvroRowDataSerializationSchema serializer = getSerializationSchema(rowType, schema);
        Schema writeSchema = AvroSchemaConverter.convertToSchema(dataType.getLogicalType());
        AvroRowDataDeserializationSchema deserializer =
                getDeserializationSchema(rowType, writeSchema);

        serializer.open(null);
        deserializer.open(null);

        assertThat(deserializer.deserialize(null)).isNull();

        RowData oriData = address2RowData(address);
        byte[] serialized = serializer.serialize(oriData);
        RowData rowData = deserializer.deserialize(serialized);
        assertThat(rowData.getArity()).isEqualTo(schema.getFields().size());
        assertThat(rowData.getInt(0)).isEqualTo(address.getNum());
        assertThat(rowData.getString(1).toString()).isEqualTo(address.getStreet());
        if (schema != ADDRESS_SCHEMA_COMPATIBLE) {
            assertThat(rowData.getString(2).toString()).isEqualTo(address.getCity());
            assertThat(rowData.getString(3).toString()).isEqualTo(address.getState());
            assertThat(rowData.getString(4).toString()).isEqualTo(address.getZip());
        }
    }

    // ------------------------------------------------------------------------
    //  Utilities
    // ------------------------------------------------------------------------

    private static Schema createEnumSchema(String... symbols) {
        return SchemaBuilder.record("MyRecord")
                .namespace("org.example")
                .fields()
                .name("type")
                .type(SchemaBuilder.enumeration("MyEnumType").symbols(symbols))
                .noDefault()
                .endRecord();
    }

    private static AvroRowDataSerializationSchema getSerializationSchema(
            RowType rowType, Schema avroSchema) {
        ConfluentSchemaRegistryCoder registryCoder =
                new ConfluentSchemaRegistryCoder(SUBJECT, client);
        return new AvroRowDataSerializationSchema(
                rowType,
                new RegistryAvroSerializationSchema<GenericRecord>(
                        GenericRecord.class, avroSchema, () -> registryCoder),
                RowDataToAvroConverters.createConverter(rowType));
    }

    private static AvroRowDataDeserializationSchema getDeserializationSchema(
            RowType rowType, Schema avroSchema) {
        ConfluentSchemaRegistryCoder registryCoder =
                new ConfluentSchemaRegistryCoder(SUBJECT, client);
        return new AvroRowDataDeserializationSchema(
                // the constructor is only open to subclasses
                new RegistryAvroDeserializationSchema<GenericRecord>(
                        GenericRecord.class,
                        avroSchema,
                        () -> registryCoder,
                        AvroEncoding.BINARY,
                        true) {},
                AvroToRowDataConverters.createRowConverter(rowType),
                InternalTypeInfo.of(rowType));
    }

    private static RowData address2RowData(Address address) {
        GenericRowData rowData = new GenericRowData(5);
        rowData.setField(0, address.getNum());
        rowData.setField(1, new BinaryStringData(address.getStreet().toString()));
        rowData.setField(2, new BinaryStringData(address.getCity().toString()));
        rowData.setField(3, new BinaryStringData(address.getState().toString()));
        rowData.setField(4, new BinaryStringData(address.getZip().toString()));
        return rowData;
    }
}
