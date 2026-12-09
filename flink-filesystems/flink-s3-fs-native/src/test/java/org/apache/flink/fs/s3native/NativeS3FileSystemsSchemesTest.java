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

package org.apache.flink.fs.s3native;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.FileSystem;

import org.junit.jupiter.api.Test;

import java.net.URI;

import static org.assertj.core.api.Assertions.assertThat;

class NativeS3FileSystemsSchemesTest {

    @Test
    void testS3Factory() throws Exception {
        testFactory("s3");
    }

    @Test
    void testS3AFactory() throws Exception {
        testFactory("s3a");
    }

    @Test
    void testS3PFactory() throws Exception {
        testFactory("s3p");
    }

    private static void testFactory(String scheme) throws Exception {
        Configuration config = new Configuration();
        config.setString("s3.access-key", "test-access-key");
        config.setString("s3.secret-key", "test-secret-key");
        config.setString("s3.region", "us-east-1");
        FileSystem.initialize(config, null);
        try {
            FileSystem fs = FileSystem.get(URI.create(scheme + "://test-bucket/"));
            assertThat(fs).isInstanceOf(NativeS3FileSystem.class);
            ((NativeS3FileSystem) fs).close();
        } finally {
            FileSystem.initialize(new Configuration(), null);
        }
    }
}
