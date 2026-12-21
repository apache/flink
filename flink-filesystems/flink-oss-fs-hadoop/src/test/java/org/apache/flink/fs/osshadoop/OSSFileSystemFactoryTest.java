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

package org.apache.flink.fs.osshadoop;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.fs.hdfs.HadoopFileSystem;

import org.junit.jupiter.api.Test;

import java.net.URI;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for the {@link OSSFileSystemFactory}. */
class OSSFileSystemFactoryTest {

    private static final String CREDENTIALS_PROVIDER =
            "com.aliyun.oss.common.auth.EnvironmentVariableCredentialsProvider";

    @Test
    void testHadoopConfiguration() {
        final Configuration conf = new Configuration();
        conf.setString("fs.oss.endpoint", "http://localhost");
        conf.setString("fs.oss.accessKeyId", "test-access-key-id");
        conf.setString("fs.oss.accessKeySecret", "test-access-key-secret");
        conf.setString("fs.oss.credentials.provider", CREDENTIALS_PROVIDER);
        conf.setString("fs.s3a.endpoint", "http://localhost");

        final OSSFileSystemFactory factory = new OSSFileSystemFactory();
        factory.configure(conf);
        final org.apache.hadoop.conf.Configuration hadoopConfig = factory.getHadoopConfiguration();

        assertThat(hadoopConfig.get("fs.oss.endpoint")).isEqualTo("http://localhost");
        assertThat(hadoopConfig.get("fs.oss.accessKeyId")).isEqualTo("test-access-key-id");
        assertThat(hadoopConfig.get("fs.oss.accessKeySecret")).isEqualTo("test-access-key-secret");
        assertThat(hadoopConfig.get("fs.oss.credentials.provider")).isEqualTo(CREDENTIALS_PROVIDER);
        assertThat(hadoopConfig.get("fs.s3a.endpoint")).isNull();
    }

    /** The provider reads its environment variables on the first request, not on create. */
    @Test
    void testCreateWithCredentialsProvider() throws Exception {
        final Configuration conf = new Configuration();
        conf.setString("fs.oss.endpoint", "http://localhost");
        conf.setString("fs.oss.credentials.provider", CREDENTIALS_PROVIDER);

        final OSSFileSystemFactory factory = new OSSFileSystemFactory();
        factory.configure(conf);
        final HadoopFileSystem fs =
                (HadoopFileSystem) factory.create(URI.create("oss://test-bucket/"));

        try {
            assertThat(fs.getUri()).isEqualTo(URI.create("oss://test-bucket"));
        } finally {
            fs.getHadoopFileSystem().close();
        }
    }
}
