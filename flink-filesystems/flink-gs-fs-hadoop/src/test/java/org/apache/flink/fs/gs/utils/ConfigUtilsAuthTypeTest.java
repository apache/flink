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

package org.apache.flink.fs.gs.utils;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.fs.gs.TestUtils;
import org.apache.flink.testutils.logging.LoggerAuditingExtension;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration;
import com.google.cloud.hadoop.util.HadoopConfigurationProperty;
import com.google.cloud.hadoop.util.HadoopCredentialsConfiguration.AuthenticationType;
import org.apache.hadoop.security.alias.CredentialProvider;
import org.apache.hadoop.security.alias.CredentialProviderFactory;
import org.assertj.core.api.Condition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.event.Level;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static com.google.cloud.hadoop.util.HadoopCredentialsConfiguration.AuthenticationType.APPLICATION_DEFAULT;
import static com.google.cloud.hadoop.util.HadoopCredentialsConfiguration.AuthenticationType.COMPUTE_ENGINE;
import static com.google.cloud.hadoop.util.HadoopCredentialsConfiguration.AuthenticationType.SERVICE_ACCOUNT_JSON_KEYFILE;
import static com.google.cloud.hadoop.util.HadoopCredentialsConfiguration.AuthenticationType.UNAUTHENTICATED;
import static com.google.cloud.hadoop.util.HadoopCredentialsConfiguration.AuthenticationType.USER_CREDENTIALS;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests which credentials gcs-connector and the RecoverableWriter use, and that Flink warns when
 * they differ. Without 'gs.auth.type', gcs-connector uses the credentials that 2.2 selected in
 * GoogleHadoopFileSystemBase#getCredential and CredentialFactory#getCredential.
 */
class ConfigUtilsAuthTypeTest {

    private static final String CONF_DIR = "/hadoop/conf";

    private static final String APPLICATION_CREDENTIALS = "/opt/application.json";

    private static final String KEYFILE = "/opt/keyfile.json";

    @RegisterExtension
    private final LoggerAuditingExtension warnings =
            new LoggerAuditingExtension(ConfigUtils.class, Level.WARN);

    private static Stream<Case> cases() {
        return Stream.of(
                new Case("nothing set").connector(COMPUTE_ENGINE),
                new Case("GOOGLE_APPLICATION_CREDENTIALS")
                        .env()
                        .connector(APPLICATION_DEFAULT)
                        .writer(APPLICATION_CREDENTIALS),
                new Case("keyfile in core-site.xml")
                        .coreSite("google.cloud.auth.service.account.json.keyfile", KEYFILE)
                        .connector(SERVICE_ACCOUNT_JSON_KEYFILE)
                        .writer(KEYFILE),
                // the RecoverableWriter only reads the keyfile under the google.cloud. prefix
                new Case("keyfile in the Flink configuration")
                        .flink("gs.auth.service.account.json.keyfile", KEYFILE)
                        .connector(SERVICE_ACCOUNT_JSON_KEYFILE),
                // 2.2 prefers the keyfile, the RecoverableWriter the environment variable
                new Case("keyfile and GOOGLE_APPLICATION_CREDENTIALS")
                        .env()
                        .coreSite("google.cloud.auth.service.account.json.keyfile", KEYFILE)
                        .connector(SERVICE_ACCOUNT_JSON_KEYFILE)
                        .writer(APPLICATION_CREDENTIALS)
                        .warns(),
                // 2.2 used the P12 keyfile, which 3.x doesn't support
                new Case("P12 keyfile and GOOGLE_APPLICATION_CREDENTIALS")
                        .env()
                        .coreSite("google.cloud.auth.service.account.keyfile", "/opt/key.p12")
                        .connector(COMPUTE_ENGINE)
                        .writer(APPLICATION_CREDENTIALS)
                        .unsupported("google.cloud.auth.service.account.keyfile")
                        .warns(),
                new Case("deprecated P12 keyfile key and GOOGLE_APPLICATION_CREDENTIALS")
                        .env()
                        .coreSite("google.cloud.service.account.auth.keyfile", "/opt/key.p12")
                        .connector(COMPUTE_ENGINE)
                        .writer(APPLICATION_CREDENTIALS)
                        .unsupported("google.cloud.service.account.auth.keyfile")
                        .warns(),
                // 2.2 used the private key in the configuration, which 3.x doesn't support
                new Case("private key and GOOGLE_APPLICATION_CREDENTIALS")
                        .env()
                        .coreSite("google.cloud.auth.service.account.private.key.id", "id")
                        .coreSite("google.cloud.auth.service.account.private.key", "key")
                        .connector(COMPUTE_ENGINE)
                        .writer(APPLICATION_CREDENTIALS)
                        .unsupported("google.cloud.auth.service.account.private.key.id")
                        .warns(),
                // 2.2 used the access token provider, whose class 3.x reads from another key
                new Case("access token provider and GOOGLE_APPLICATION_CREDENTIALS")
                        .env()
                        .flink("gs.auth.access.token.provider.impl", "com.example.Provider")
                        .connector(COMPUTE_ENGINE)
                        .writer(APPLICATION_CREDENTIALS)
                        .unsupported("fs.gs.auth.access.token.provider.impl")
                        .warns(),
                new Case("user credentials")
                        .coreSite("google.cloud.auth.client.id", "client")
                        .coreSite("google.cloud.auth.client.secret", "secret")
                        .coreSite("google.cloud.auth.refresh.token", "token")
                        .connector(USER_CREDENTIALS),
                new Case("user credentials and GOOGLE_APPLICATION_CREDENTIALS")
                        .env()
                        .coreSite("google.cloud.auth.client.id", "client")
                        .coreSite("google.cloud.auth.client.secret", "secret")
                        .coreSite("google.cloud.auth.refresh.token", "token")
                        .connector(APPLICATION_DEFAULT)
                        .writer(APPLICATION_CREDENTIALS),
                // 2.2 failed without service accounts, unless null credentials were enabled
                new Case("service accounts disabled")
                        .env()
                        .coreSite("google.cloud.auth.service.account.enable", "false")
                        .connector(COMPUTE_ENGINE),
                new Case("null credentials")
                        .env()
                        .coreSite("google.cloud.auth.service.account.enable", "false")
                        .coreSite("google.cloud.auth.null.enable", "true")
                        .connector(UNAUTHENTICATED),
                // the RecoverableWriter doesn't read the deprecated key
                new Case("service accounts disabled with the deprecated key")
                        .env()
                        .coreSite("google.cloud.enable.service.account.auth", "false")
                        .connector(COMPUTE_ENGINE)
                        .writer(APPLICATION_CREDENTIALS)
                        .warns(),
                new Case("gs.auth.type set to the RecoverableWriter credentials")
                        .env()
                        .flink("gs.auth.type", "APPLICATION_DEFAULT")
                        .connector(APPLICATION_DEFAULT)
                        .writer(APPLICATION_CREDENTIALS),
                new Case("gs.auth.type set to other credentials")
                        .env()
                        .flink("gs.auth.type", "COMPUTE_ENGINE")
                        .connector(COMPUTE_ENGINE)
                        .writer(APPLICATION_CREDENTIALS)
                        .warns(),
                new Case("google.cloud.auth.type set to other credentials")
                        .coreSite("google.cloud.auth.service.account.json.keyfile", KEYFILE)
                        .coreSite("google.cloud.auth.type", "APPLICATION_DEFAULT")
                        .connector(APPLICATION_DEFAULT)
                        .writer(KEYFILE)
                        .warns());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("cases")
    void selectsCredentials(Case testCase) {
        final Map<String, String> envs = new HashMap<>();
        envs.put("HADOOP_CONF_DIR", CONF_DIR);
        if (testCase.env) {
            envs.put("GOOGLE_APPLICATION_CREDENTIALS", APPLICATION_CREDENTIALS);
        }
        final Map<String, GoogleCredentials> credentialsFiles = new HashMap<>();
        credentialsFiles.put(APPLICATION_CREDENTIALS, GoogleCredentials.newBuilder().build());
        credentialsFiles.put(KEYFILE, GoogleCredentials.newBuilder().build());
        final TestingConfigContext configContext =
                new TestingConfigContext(
                        envs,
                        Collections.singletonMap(
                                CONF_DIR, TestUtils.hadoopConfigFromMap(testCase.coreSite)),
                        credentialsFiles);

        final org.apache.hadoop.conf.Configuration hadoopConfig =
                ConfigUtils.getHadoopConfiguration(
                        Configuration.fromMap(testCase.flinkOptions), configContext);

        assertThat(connectorAuthType(hadoopConfig)).isEqualTo(testCase.connectorAuthType);
        if (testCase.writerCredentials == null) {
            assertThat(ConfigUtils.getStorageCredentials(hadoopConfig, configContext)).isEmpty();
        } else {
            assertThat(ConfigUtils.getStorageCredentials(hadoopConfig, configContext))
                    .containsSame(credentialsFiles.get(testCase.writerCredentials));
        }
        final List<Condition<String>> expectedWarnings = new ArrayList<>();
        if (testCase.unsupportedKey != null) {
            expectedWarnings.add(containing("doesn't read '" + testCase.unsupportedKey + "'"));
        }
        if (testCase.warns) {
            final AuthenticationType writerAuthType =
                    testCase.writerCredentials.equals(APPLICATION_CREDENTIALS)
                            ? APPLICATION_DEFAULT
                            : SERVICE_ACCOUNT_JSON_KEYFILE;
            expectedWarnings.add(
                    containing(
                            testCase.writerCredentials,
                            "uses " + testCase.connectorAuthType + " credentials",
                            "to " + writerAuthType));
        }
        assertThat(warnings.getMessages()).hasSameSizeAs(expectedWarnings);
        for (Condition<String> expectedWarning : expectedWarnings) {
            assertThat(warnings.getMessages()).haveExactly(1, expectedWarning);
        }
    }

    @Test
    void readsUserCredentialSecretsFromCredentialProvider(@TempDir Path tempDir) throws Exception {
        final String providerPath =
                "localjceks://file" + tempDir.resolve("credentials.jceks").toAbsolutePath();
        final org.apache.hadoop.conf.Configuration providerConfig =
                new org.apache.hadoop.conf.Configuration(false);
        providerConfig.set(CredentialProviderFactory.CREDENTIAL_PROVIDER_PATH, providerPath);
        final CredentialProvider provider =
                CredentialProviderFactory.getProviders(providerConfig).get(0);
        provider.createCredentialEntry("fs.gs.auth.client.secret", "secret".toCharArray());
        provider.createCredentialEntry("fs.gs.auth.refresh.token", "token".toCharArray());
        provider.flush();

        final Map<String, String> coreSite = new HashMap<>();
        coreSite.put(CredentialProviderFactory.CREDENTIAL_PROVIDER_PATH, providerPath);
        coreSite.put("google.cloud.auth.client.id", "client");
        final org.apache.hadoop.conf.Configuration hadoopConfig =
                ConfigUtils.getHadoopConfiguration(
                        new Configuration(),
                        new TestingConfigContext(
                                Collections.singletonMap("HADOOP_CONF_DIR", CONF_DIR),
                                Collections.singletonMap(
                                        CONF_DIR, TestUtils.hadoopConfigFromMap(coreSite)),
                                Collections.emptyMap()));

        assertThat(connectorAuthType(hadoopConfig)).isEqualTo(USER_CREDENTIALS);
    }

    private static Condition<String> containing(String... parts) {
        return new Condition<>(
                message -> Arrays.stream(parts).allMatch(message::contains),
                "containing %s",
                Arrays.toString(parts));
    }

    /** Reads the authentication type the way gcs-connector does. */
    private static AuthenticationType connectorAuthType(
            org.apache.hadoop.conf.Configuration hadoopConfig) {
        return new HadoopConfigurationProperty<>(".auth.type", COMPUTE_ENGINE)
                .withPrefixes(GoogleHadoopFileSystemConfiguration.CONFIG_KEY_PREFIXES)
                .get(hadoopConfig, hadoopConfig::getEnum);
    }

    private static final class Case {
        private final String name;
        private final Map<String, String> flinkOptions = new HashMap<>();
        private final Map<String, String> coreSite = new HashMap<>();
        private boolean env;
        private AuthenticationType connectorAuthType;
        private String writerCredentials;
        private String unsupportedKey;
        private boolean warns;

        private Case(String name) {
            this.name = name;
        }

        private Case env() {
            env = true;
            return this;
        }

        private Case flink(String key, String value) {
            flinkOptions.put(key, value);
            return this;
        }

        private Case coreSite(String key, String value) {
            coreSite.put(key, value);
            return this;
        }

        private Case connector(AuthenticationType authType) {
            connectorAuthType = authType;
            return this;
        }

        private Case writer(String credentialsFile) {
            writerCredentials = credentialsFile;
            return this;
        }

        private Case unsupported(String key) {
            unsupportedKey = key;
            return this;
        }

        private Case warns() {
            warns = true;
            return this;
        }

        @Override
        public String toString() {
            return name;
        }
    }
}
