/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.formats.csv;

import org.apache.flink.api.common.io.InputStreamFSInputWrapper;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.file.src.reader.StreamFormat;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.util.FlinkUserCodeClassLoaders;
import org.apache.flink.util.InstantiationUtil;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.dataformat.csv.CsvSchema;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.net.URL;
import java.net.URLClassLoader;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link PythonCsvUtils}. */
class PythonCsvUtilsTest {

    @Test
    void testCreatesCsvReaderFormatAcrossClassLoaders() throws Exception {
        final DataType rowType =
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.INT()),
                        DataTypes.FIELD("name", DataTypes.STRING()));
        final CsvSchema schema =
                CsvSchema.builder()
                        .addNumberColumn("id")
                        .addColumn("name")
                        .build()
                        .withNullValue("NULL");
        final URL pythonClasses =
                PythonCsvUtils.class.getProtectionDomain().getCodeSource().getLocation();

        // Load PythonCsvUtils from the Python artifact and delegate to the parent for flink-csv.
        try (URLClassLoader loader =
                FlinkUserCodeClassLoaders.childFirst(
                        new URL[] {pythonClasses},
                        CsvReaderFormat.class.getClassLoader(),
                        new String[0],
                        ignored -> {},
                        false)) {
            final Class<?> pythonCsvUtils = loader.loadClass(PythonCsvUtils.class.getName());
            assertThat(pythonCsvUtils.getClassLoader()).isSameAs(loader);
            assertThat(loader.loadClass(CsvReaderFormat.class.getName()))
                    .isSameAs(CsvReaderFormat.class);

            final Object format =
                    pythonCsvUtils
                            .getMethod("createCsvReaderFormat", CsvSchema.class, DataType.class)
                            .invoke(null, schema, rowType);
            final CsvReaderFormat<?> restoredFormat =
                    InstantiationUtil.deserializeObject(
                            InstantiationUtil.serializeObject(format), loader);

            final byte[] csv = "42,Alice\n43,NULL\n".getBytes(UTF_8);
            try (StreamFormat.Reader<?> reader =
                    restoredFormat.createReader(
                            new Configuration(),
                            new InputStreamFSInputWrapper(new ByteArrayInputStream(csv)))) {
                final RowData first = (RowData) reader.read();
                assertThat(first.getInt(0)).isEqualTo(42);
                assertThat(first.getString(1)).isEqualTo(StringData.fromString("Alice"));

                final RowData second = (RowData) reader.read();
                assertThat(second.getInt(0)).isEqualTo(43);
                assertThat(second.isNullAt(1)).isTrue();

                assertThat(reader.read()).isNull();
            }
        }
    }
}
