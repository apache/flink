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
import org.apache.flink.formats.avro.utils.TestDataGenerator;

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
import java.util.Collections;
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

    @ParameterizedTest
    @EnumSource(AvroEncoding.class)
    void testDeserializeRecoversFromCorruptMessage(AvroEncoding encoding) throws IOException {
        // Schema with a 2-branch union so a corrupt tag triggers an
        // ArrayIndexOutOfBoundsException mid-read (FLINK-34474 reproducer).
        Schema schema = Schema.createRecord("corruptTest", null, null, false);
        schema.setFields(
                Collections.singletonList(
                        new Schema.Field(
                                "f",
                                Schema.createUnion(
                                        Schema.create(Schema.Type.STRING),
                                        Schema.create(Schema.Type.INT)))));

        RegistryAvroDeserializationSchema<GenericRecord> deserializer =
                new RegistryAvroDeserializationSchema<>(
                        GenericRecord.class,
                        schema,
                        () ->
                                new SchemaCoder() {
                                    @Override
                                    public Schema readSchema(InputStream in) throws IOException {
                                        // Consume the schema header (magic byte + schema id) like
                                        // a registry-backed SchemaCoder does.
                                        in.read(new byte[5]);
                                        return schema;
                                    }

                                    @Override
                                    public void writeSchema(Schema schema, OutputStream out) {
                                        // do nothing
                                    }
                                },
                        encoding);

        GenericRecord valid = new GenericData.Record(schema);
        valid.put("f", "hello");
        byte[] validBytes = withSchemaHeader(writeRecord(valid, schema, encoding));

        // The leading byte (100) is an out-of-range union tag in binary and an invalid JSON
        // token in JSON, so decoding fails mid-message either way. In binary mode the
        // trailing bytes stay behind in the pooled BinaryDecoder's internal buffer and poison
        // the next read unless the decoder is reset (FLINK-34474); the JSON decoder is
        // reconfigured for every message, which clears any leftover parse state.
        byte[] corrupt = withSchemaHeader(new byte[] {100, 0, 0, 0, 0, 0, 0, 0});

        assertThat(deserializer.deserialize(validBytes)).isEqualTo(valid);
        assertThatThrownBy(() -> deserializer.deserialize(corrupt)).isInstanceOf(Exception.class);
        // FLINK-34474: a subsequent valid message must still deserialize,
        // instead of being poisoned by the prior failed read.
        assertThat(deserializer.deserialize(validBytes)).isEqualTo(valid);
    }

    private static byte[] withSchemaHeader(byte[] payload) {
        byte[] message = new byte[payload.length + 5];
        System.arraycopy(payload, 0, message, 5, payload.length);
        return message;
    }
}
