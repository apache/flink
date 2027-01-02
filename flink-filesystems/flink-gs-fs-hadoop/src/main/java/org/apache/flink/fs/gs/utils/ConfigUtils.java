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
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.runtime.util.HadoopConfigLoader;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration;
import com.google.cloud.hadoop.util.HadoopConfigurationProperty;
import com.google.cloud.hadoop.util.HadoopCredentialsConfiguration;
import com.google.cloud.hadoop.util.HadoopCredentialsConfiguration.AuthenticationType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.util.Collections;
import java.util.Optional;
import java.util.function.BiFunction;

/** Utilities class for configuration of Hadoop and Google Storage. */
public class ConfigUtils {

    private static final Logger LOGGER = LoggerFactory.getLogger(ConfigUtils.class);

    private static final String HADOOP_CONFIG_PREFIX = "fs.gs.";

    private static final String[] FLINK_CONFIG_PREFIXES = {"gs.", HADOOP_CONFIG_PREFIX};

    private static final String[][] MIRRORED_CONFIG_KEYS = {};

    private static final String FLINK_SHADING_PREFIX = "";

    private static final String HADOOP_OPTION_ENABLE_SERVICE_ACCOUNT =
            "google.cloud.auth.service.account.enable";

    private static final String HADOOP_OPTION_SERVICE_ACCOUNT_JSON_KEYFILE =
            "google.cloud.auth.service.account.json.keyfile";

    private static final String HADOOP_OPTION_AUTH_TYPE = "fs.gs.auth.type";

    private static final String GOOGLE_APPLICATION_CREDENTIALS = "GOOGLE_APPLICATION_CREDENTIALS";

    private static final HadoopConfigurationProperty<AuthenticationType> CONNECTOR_AUTH_TYPE =
            HadoopCredentialsConfiguration.AUTHENTICATION_TYPE_SUFFIX;

    /**
     * Loads the Hadoop configuration, by loading from a Hadoop conf dir (if one exists) and then
     * overlaying properties derived from the Flink config.
     *
     * @param flinkConfig The Flink config
     * @param configContext The config context.
     * @return The Hadoop config.
     */
    public static org.apache.hadoop.conf.Configuration getHadoopConfiguration(
            Configuration flinkConfig, ConfigContext configContext) {

        // create a starting hadoop configuration
        org.apache.hadoop.conf.Configuration hadoopConfig =
                new org.apache.hadoop.conf.Configuration();

        // look for a hadoop configuration directory and load configuration from it if found
        Optional<String> hadoopConfigDir =
                Optional.ofNullable(flinkConfig.get(CoreOptions.FLINK_HADOOP_CONF_DIR));
        if (!hadoopConfigDir.isPresent()) {
            hadoopConfigDir = configContext.getenv("HADOOP_CONF_DIR");
        }
        hadoopConfigDir.ifPresent(
                configDir -> {
                    LOGGER.info("Loading Hadoop config resources from {}", configDir);
                    hadoopConfig.addResource(configContext.loadHadoopConfigFromDir(configDir));
                });

        // now, load hadoop config from flink and add to base hadoop config
        HadoopConfigLoader hadoopConfigLoader =
                new HadoopConfigLoader(
                        FLINK_CONFIG_PREFIXES,
                        MIRRORED_CONFIG_KEYS,
                        HADOOP_CONFIG_PREFIX,
                        Collections.emptySet(),
                        Collections.emptySet(),
                        FLINK_SHADING_PREFIX);
        hadoopConfigLoader.setFlinkConfig(flinkConfig);
        org.apache.hadoop.conf.Configuration flinkHadoopConfig =
                hadoopConfigLoader.getOrLoadHadoopConfig();
        hadoopConfig.addResource(flinkHadoopConfig);

        // reload the config resources and return it
        hadoopConfig.reloadConfiguration();

        if (!findConnectorKey(hadoopConfig, CONNECTOR_AUTH_TYPE.getKey()).isPresent()) {
            final Optional<AuthenticationType> authType =
                    getConnector2AuthType(hadoopConfig, configContext);
            if (authType.isPresent()) {
                LOGGER.info(
                        "Setting '{}' to {}, the credentials that gcs-connector 2.x used for this"
                                + " configuration",
                        HADOOP_OPTION_AUTH_TYPE,
                        authType.get());
                hadoopConfig.setEnum(HADOOP_OPTION_AUTH_TYPE, authType.get());
            }
        }
        return hadoopConfig;
    }

    /**
     * Returns the authentication type for the credentials that gcs-connector 2.x used when no
     * authentication type is set, so that the upgrade to 3.x keeps them. Empty if 2.x used the
     * Compute Engine credentials, which 3.x uses by default, or credentials that 3.x doesn't
     * support.
     */
    private static Optional<AuthenticationType> getConnector2AuthType(
            org.apache.hadoop.conf.Configuration hadoopConfig, ConfigContext configContext) {
        // 2.2 used an access token provider before any other credentials, and 3.x reads the
        // provider class from another key
        if (isConnectorKeySet(hadoopConfig, ".auth.access.token.provider.impl")) {
            return unsupportedConnector2Option(hadoopConfig, ".auth.access.token.provider.impl");
        }
        // the order of CredentialFactory#getCredential in gcs-connector 2.2
        final boolean serviceAccountEnabled =
                findConnectorKey(
                                hadoopConfig,
                                ".auth.service.account.enable",
                                ".enable.service.account.auth")
                        .map(key -> hadoopConfig.getBoolean(key, true))
                        .orElse(true);
        if (!serviceAccountEnabled) {
            final boolean nullCredentialsEnabled =
                    findConnectorKey(hadoopConfig, ".auth.null.enable")
                            .map(key -> hadoopConfig.getBoolean(key, false))
                            .orElse(false);
            return nullCredentialsEnabled
                    ? Optional.of(AuthenticationType.UNAUTHENTICATED)
                    : Optional.empty();
        }
        if (isConnectorPasswordSet(hadoopConfig, ".auth.service.account.private.key.id")) {
            return unsupportedConnector2Option(
                    hadoopConfig, ".auth.service.account.private.key.id");
        }
        if (isConnectorKeySet(
                hadoopConfig,
                HadoopCredentialsConfiguration.SERVICE_ACCOUNT_JSON_KEYFILE_SUFFIX.getKey())) {
            return Optional.of(AuthenticationType.SERVICE_ACCOUNT_JSON_KEYFILE);
        }
        if (isConnectorKeySet(
                hadoopConfig, ".auth.service.account.keyfile", ".service.account.auth.keyfile")) {
            return unsupportedConnector2Option(
                    hadoopConfig, ".auth.service.account.keyfile", ".service.account.auth.keyfile");
        }
        if (configContext.getenv(GOOGLE_APPLICATION_CREDENTIALS).isPresent()) {
            return Optional.of(AuthenticationType.APPLICATION_DEFAULT);
        }
        if (isConnectorKeySet(
                        hadoopConfig, HadoopCredentialsConfiguration.AUTH_CLIENT_ID_SUFFIX.getKey())
                && isConnectorPasswordSet(
                        hadoopConfig,
                        HadoopCredentialsConfiguration.AUTH_CLIENT_SECRET_SUFFIX.getKey())
                && isConnectorPasswordSet(
                        hadoopConfig,
                        HadoopCredentialsConfiguration.AUTH_REFRESH_TOKEN_SUFFIX.getKey())) {
            return Optional.of(AuthenticationType.USER_CREDENTIALS);
        }
        return Optional.empty();
    }

    private static Optional<AuthenticationType> unsupportedConnector2Option(
            org.apache.hadoop.conf.Configuration hadoopConfig, String... keys) {
        LOGGER.warn(
                "gcs-connector 3.x doesn't read '{}', which selected the credentials in 2.x. Set"
                        + " '{}' to choose the credentials; without it, gcs-connector uses the"
                        + " Compute Engine credentials.",
                findConnectorKey(hadoopConfig, keys).orElse(keys[0]),
                HADOOP_OPTION_AUTH_TYPE);
        return Optional.empty();
    }

    private static boolean isConnectorKeySet(
            org.apache.hadoop.conf.Configuration hadoopConfig, String... keys) {
        return findConnectorKey(hadoopConfig, keys)
                .map(hadoopConfig::get)
                .filter(value -> !value.isEmpty())
                .isPresent();
    }

    /**
     * Like gcs-connector 2.2 for secrets, also looks the key up in the Hadoop credential providers.
     */
    private static boolean isConnectorPasswordSet(
            org.apache.hadoop.conf.Configuration hadoopConfig, String key) {
        final String lookupKey =
                findConnectorKey(hadoopConfig, key)
                        .orElse(
                                GoogleHadoopFileSystemConfiguration.CONFIG_KEY_PREFIXES.get(0)
                                        + key);
        try {
            return hadoopConfig.getPassword(lookupKey) != null;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Returns the first of the given keys, under each gcs-connector key prefix, that is set, in the
     * order in which gcs-connector looks them up.
     */
    private static Optional<String> findConnectorKey(
            org.apache.hadoop.conf.Configuration hadoopConfig, String... keys) {
        for (String prefix : GoogleHadoopFileSystemConfiguration.CONFIG_KEY_PREFIXES) {
            for (String key : keys) {
                if (hadoopConfig.get(prefix + key) != null) {
                    return Optional.of(prefix + key);
                }
            }
        }
        return Optional.empty();
    }

    /**
     * Creates an (optional) GoogleCredentials instance for the given Hadoop config and environment.
     *
     * @param hadoopConfig The Hadoop config.
     * @param configContext The config context.
     * @return The optional GoogleCredentials instance.
     */
    public static Optional<GoogleCredentials> getStorageCredentials(
            org.apache.hadoop.conf.Configuration hadoopConfig, ConfigContext configContext) {

        // RecoverableWriter credential order:
        // 1) only use service credentials at all if Hadoop
        // "google.cloud.auth.service.account.enable" is true (default: true)
        // 2) use GOOGLE_APPLICATION_CREDENTIALS as location of credentials, if supplied
        // 3) use Hadoop "google.cloud.auth.service.account.json.keyfile" as location of
        // credentials, if supplied
        // 4) set no credentials, so that the Storage client uses the application default
        // credentials

        // store any credentials we are to use, here
        Optional<String> credentialsPath = Optional.empty();
        // the gcs-connector authentication type that uses the same credentials
        AuthenticationType matchingAuthType = null;

        // only look for credentials if service account support is enabled
        boolean enableServiceAccount =
                hadoopConfig.getBoolean(HADOOP_OPTION_ENABLE_SERVICE_ACCOUNT, true);
        if (enableServiceAccount) {

            // load google application credentials, and then fall back to
            // "google.cloud.auth.service.account.json.keyfile" from Hadoop
            credentialsPath = configContext.getenv(GOOGLE_APPLICATION_CREDENTIALS);
            if (credentialsPath.isPresent()) {
                matchingAuthType = AuthenticationType.APPLICATION_DEFAULT;
                LOGGER.info(
                        "GSRecoverableWriter is using GOOGLE_APPLICATION_CREDENTIALS at {}",
                        credentialsPath.get());
            } else {
                matchingAuthType = AuthenticationType.SERVICE_ACCOUNT_JSON_KEYFILE;
                credentialsPath =
                        Optional.ofNullable(
                                hadoopConfig.get(HADOOP_OPTION_SERVICE_ACCOUNT_JSON_KEYFILE));
                credentialsPath.ifPresent(
                        path ->
                                LOGGER.info(
                                        "GSRecoverableWriter is using credentials from Hadoop at {}",
                                        path));
            }
        }

        // if we have a credentials path, load and return the credentials; otherwise, return empty
        if (credentialsPath.isPresent()) {
            LOGGER.info(
                    "Creating GSRecoverableWriter using credentials from {}",
                    credentialsPath.get());
            final AuthenticationType connectorAuthType =
                    findConnectorKey(hadoopConfig, CONNECTOR_AUTH_TYPE.getKey())
                            .map(key -> hadoopConfig.getEnum(key, CONNECTOR_AUTH_TYPE.getDefault()))
                            .orElse(CONNECTOR_AUTH_TYPE.getDefault());
            if (connectorAuthType != matchingAuthType) {
                LOGGER.warn(
                        "GSRecoverableWriter uses the credentials from {}, but gcs-connector uses"
                                + " {} credentials. Set 'gs.auth.type' to {} to use the same"
                                + " credentials for both.",
                        credentialsPath.get(),
                        connectorAuthType,
                        matchingAuthType);
            }
            GoogleCredentials credentials =
                    configContext.loadStorageCredentialsFromFile(credentialsPath.get());
            return Optional.of(credentials);
        } else {
            LOGGER.info("Creating GSRecoverableWriter using application default credentials");
            return Optional.empty();
        }
    }

    public static Optional<String> getGcsRootUrl(
            org.apache.hadoop.conf.Configuration hadoopConfig) {
        // Ignore the default value, only returning a value if actually included in the config
        BiFunction<String, String, String> getterFn = (key, defaultValue) -> hadoopConfig.get(key);
        String value = GoogleHadoopFileSystemConfiguration.GCS_ROOT_URL.get(hadoopConfig, getterFn);
        return Optional.ofNullable(value);
    }

    /**
     * Helper to serialize a Hadoop config to a string, for logging.
     *
     * @param hadoopConfig The Hadoop config.
     * @return A string with the Hadoop properties.
     * @throws RuntimeException On underlying IO failure
     */
    public static String stringifyHadoopConfig(org.apache.hadoop.conf.Configuration hadoopConfig)
            throws RuntimeException {
        try (Writer writer = new StringWriter()) {
            org.apache.hadoop.conf.Configuration.dumpConfiguration(hadoopConfig, writer);
            return writer.toString();
        } catch (IOException ex) {
            throw new RuntimeException(ex);
        }
    }

    /**
     * Interface that provides context-specific config helper functions, factored out to support
     * unit testing. *
     */
    public interface ConfigContext {
        /**
         * Returns a named environment variable.
         *
         * @param name Name of variable
         * @return Value of variable
         */
        Optional<String> getenv(String name);

        /**
         * Loads the Hadoop configuration from a directory.
         *
         * @param configDir The Hadoop config directory.
         * @return The Hadoop configuration.
         */
        org.apache.hadoop.conf.Configuration loadHadoopConfigFromDir(String configDir);

        /**
         * Loads the Google credentials from a file.
         *
         * @param credentialsPath The path of the credentials file.
         * @return The Google credentials.
         */
        GoogleCredentials loadStorageCredentialsFromFile(String credentialsPath);
    }
}
