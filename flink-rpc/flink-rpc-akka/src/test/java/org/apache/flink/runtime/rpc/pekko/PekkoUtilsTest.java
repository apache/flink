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

package org.apache.flink.runtime.rpc.pekko;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RpcOptions;
import org.apache.flink.configuration.SecurityOptions;
import org.apache.flink.runtime.rpc.AddressResolution;
import org.apache.flink.runtime.rpc.RpcSystem;
import org.apache.flink.util.NetUtils;

import com.typesafe.config.Config;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for the {@link PekkoUtils}. */
class PekkoUtilsTest {

    @Test
    void getHostFromRpcURLForRemoteRpcURL() throws Exception {
        final String host = "127.0.0.1";
        final int port = 1234;

        final InetSocketAddress address = new InetSocketAddress(host, port);

        final String remoteRpcURL =
                PekkoRpcServiceUtils.getRpcUrl(
                        host,
                        port,
                        "actor",
                        AddressResolution.NO_ADDRESS_RESOLUTION,
                        PekkoRpcServiceUtils.Protocol.TCP);

        final InetSocketAddress result = PekkoUtils.getInetSocketAddressFromRpcURL(remoteRpcURL);

        assertThat(result).isEqualTo(address);
    }

    @Test
    void getHostFromRpcURLThrowsExceptionIfAddressCannotBeRetrieved() throws Exception {
        final String localRpcURL = "pekko://flink/user/actor";

        assertThatThrownBy(() -> PekkoUtils.getInetSocketAddressFromRpcURL(localRpcURL))
                .isInstanceOf(Exception.class);
    }

    @Test
    void getHostFromRpcURLReturnsHostAfterAtSign() throws Exception {
        final String url = "pekko.tcp://flink@localhost:1234/user/jobmanager";
        final InetSocketAddress expected = new InetSocketAddress("localhost", 1234);

        final InetSocketAddress result = PekkoUtils.getInetSocketAddressFromRpcURL(url);

        assertThat(result).isEqualTo(expected);
    }

    @Test
    void getHostFromRpcURLHandlesAkkaTcpProtocol() throws Exception {
        final String url = "pekko.tcp://flink@localhost:1234/user/jobmanager";
        final InetSocketAddress expected = new InetSocketAddress("localhost", 1234);

        final InetSocketAddress result = PekkoUtils.getInetSocketAddressFromRpcURL(url);

        assertThat(result).isEqualTo(expected);
    }

    @Test
    void getHostFromRpcURLHandlesAkkaSslTcpProtocol() throws Exception {
        final String url = "pekko.ssl.tcp://flink@localhost:1234/user/jobmanager";
        final InetSocketAddress expected = new InetSocketAddress("localhost", 1234);

        final InetSocketAddress result = PekkoUtils.getInetSocketAddressFromRpcURL(url);

        assertThat(result).isEqualTo(expected);
    }

    @Test
    void getHostFromRpcURLHandlesIPv4Addresses() throws Exception {
        final String ipv4Address = "192.168.0.1";
        final int port = 1234;
        final InetSocketAddress address = new InetSocketAddress(ipv4Address, port);

        final String url = "pekko://flink@" + ipv4Address + ":" + port + "/user/jobmanager";
        final InetSocketAddress result = PekkoUtils.getInetSocketAddressFromRpcURL(url);

        assertThat(result).isEqualTo(address);
    }

    @Test
    void getHostFromRpcURLHandlesIPv6Addresses() throws Exception {
        final String ipv6Address = "2001:db8:10:11:12:ff00:42:8329";
        final int port = 1234;
        final InetSocketAddress address = new InetSocketAddress(ipv6Address, port);

        final String url = "pekko://flink@[" + ipv6Address + "]:" + port + "/user/jobmanager";
        final InetSocketAddress result = PekkoUtils.getInetSocketAddressFromRpcURL(url);

        assertThat(result).isEqualTo(address);
    }

    @Test
    void getHostFromRpcURLHandlesIPv6AddressesTcp() throws Exception {
        final String ipv6Address = "2001:db8:10:11:12:ff00:42:8329";
        final int port = 1234;
        final InetSocketAddress address = new InetSocketAddress(ipv6Address, port);

        final String url = "pekko.tcp://flink@[" + ipv6Address + "]:" + port + "/user/jobmanager";
        final InetSocketAddress result = PekkoUtils.getInetSocketAddressFromRpcURL(url);

        assertThat(result).isEqualTo(address);
    }

    @Test
    void getHostFromRpcURLHandlesIPv6AddressesSsl() throws Exception {
        final String ipv6Address = "2001:db8:10:11:12:ff00:42:8329";
        final int port = 1234;
        final InetSocketAddress address = new InetSocketAddress(ipv6Address, port);

        final String url =
                "pekko.ssl.tcp://flink@[" + ipv6Address + "]:" + port + "/user/jobmanager";
        final InetSocketAddress result = PekkoUtils.getInetSocketAddressFromRpcURL(url);

        assertThat(result).isEqualTo(address);
    }

    @Test
    void getConfigNormalizesHostName() {
        final Configuration configuration = new Configuration();
        final String hostname = "AbC123foOBaR";
        final int port = 1234;

        final Config config = PekkoUtils.getConfig(configuration, new HostAndPort(hostname, port));

        assertThat(config.getString("pekko.remote.classic.netty.tcp.hostname"))
                .isEqualTo(NetUtils.unresolvedHostToNormalizedString(hostname));
    }

    @Test
    void getConfigDefaultsToLocalHost() throws UnknownHostException {
        final Config config = PekkoUtils.getConfig(new Configuration(), new HostAndPort("", 0));

        final String hostname = config.getString("pekko.remote.classic.netty.tcp.hostname");

        assertThat(InetAddress.getByName(hostname).isLoopbackAddress()).isTrue();
    }

    @Test
    void getConfigDefaultsToForkJoinExecutor() {
        final Config config = PekkoUtils.getConfig(new Configuration(), null);

        assertThat(config.getString("pekko.actor.default-dispatcher.executor"))
                .isEqualTo("fork-join-executor");
        assertThat(
                        config.getInt(
                                "pekko.actor.default-dispatcher.fork-join-executor.minimum-runnable"))
                .isEqualTo(-1);
    }

    @Test
    void getConfigDefaultsToRemoteForkJoinExecutor() {
        final Config config =
                PekkoUtils.getConfig(new Configuration(), new HostAndPort("localhost", 1234));

        assertThat(config.getString("pekko.remote.default-remote-dispatcher.executor"))
                .isEqualTo("fork-join-executor");
        assertThat(
                        config.getInt(
                                "pekko.remote.default-remote-dispatcher.fork-join-executor.minimum-runnable"))
                .isEqualTo(-1);
    }

    @Test
    void getConfigSetsExecutorWithThreadPriority() {
        final int threadPriority = 3;
        final int minThreads = 1;
        final int maxThreads = 3;

        final Config config =
                PekkoUtils.getConfig(
                        new Configuration(),
                        new HostAndPort("localhost", 1234),
                        null,
                        PekkoUtils.getThreadPoolExecutorConfig(
                                new RpcSystem.FixedThreadPoolExecutorConfiguration(
                                        minThreads, maxThreads, threadPriority)));

        assertThat(config.getString("pekko.actor.default-dispatcher.executor"))
                .isEqualTo("thread-pool-executor");
        assertThat(config.getInt("pekko.actor.default-dispatcher.thread-priority"))
                .isEqualTo(threadPriority);
        assertThat(
                        config.getInt(
                                "pekko.actor.default-dispatcher.thread-pool-executor.core-pool-size-min"))
                .isEqualTo(minThreads);
        assertThat(
                        config.getInt(
                                "pekko.actor.default-dispatcher.thread-pool-executor.core-pool-size-max"))
                .isEqualTo(maxThreads);
    }

    @Test
    void getConfigHandlesIPv6Address() {
        final String ipv6AddressString = "2001:db8:10:11:12:ff00:42:8329";
        final Config config =
                PekkoUtils.getConfig(new Configuration(), new HostAndPort(ipv6AddressString, 1234));

        assertThat(config.getString("pekko.remote.classic.netty.tcp.hostname"))
                .isEqualTo(NetUtils.unresolvedHostToNormalizedString(ipv6AddressString));
    }

    @Test
    void getConfigDefaultsStartupTimeoutTo10TimesOfAskTimeout() {
        final Configuration configuration = new Configuration();
        configuration.set(RpcOptions.ASK_TIMEOUT_DURATION, Duration.ofMillis(100));

        final Config config =
                PekkoUtils.getConfig(configuration, new HostAndPort("localhost", 31337));

        assertThat(config.getString("pekko.remote.startup-timeout")).isEqualTo("1000ms");
    }

    @Test
    void getConfigSslEngineProviderWithoutCertFingerprint() {
        final Configuration configuration = new Configuration();
        configuration.set(SecurityOptions.SSL_INTERNAL_ENABLED, true);

        final Config config =
                PekkoUtils.getConfig(configuration, new HostAndPort("localhost", 31337));
        final Config sslConfig = config.getConfig("pekko.remote.classic.netty.ssl");

        assertThat(sslConfig.getString("ssl-engine-provider"))
                .isEqualTo("org.apache.flink.runtime.rpc.pekko.CustomSSLEngineProvider");
        assertThat(sslConfig.getStringList("security.cert-fingerprints")).isEmpty();
    }

    @Test
    void getConfigSslEngineProviderWithCertFingerprint() {
        final Configuration configuration = new Configuration();
        configuration.set(SecurityOptions.SSL_INTERNAL_ENABLED, true);

        final String fingerprint = "A8:98:5D:3A:65:E5:E5:C4:B2:D7:D6:6D:40:C6:DD:2F:B1:9C:54:36";
        configuration.set(SecurityOptions.SSL_INTERNAL_CERT_FINGERPRINT, fingerprint);

        final Config config =
                PekkoUtils.getConfig(configuration, new HostAndPort("localhost", 31337));
        final Config sslConfig = config.getConfig("pekko.remote.classic.netty.ssl");

        assertThat(sslConfig.getString("ssl-engine-provider"))
                .isEqualTo("org.apache.flink.runtime.rpc.pekko.CustomSSLEngineProvider");
        assertThat(sslConfig.getStringList("security.cert-fingerprints")).contains(fingerprint);
    }

    @Test
    void getConfigCustomKeyOrTruststoreType() {
        final Configuration configuration = new Configuration();
        configuration.set(SecurityOptions.SSL_INTERNAL_ENABLED, true);
        configuration.set(SecurityOptions.SSL_INTERNAL_KEYSTORE_TYPE, "JKS");
        configuration.set(SecurityOptions.SSL_INTERNAL_TRUSTSTORE_TYPE, "JKS");

        final Config config =
                PekkoUtils.getConfig(configuration, new HostAndPort("localhost", 31337));
        final Config securityConfig = config.getConfig("pekko.remote.classic.netty.ssl.security");
        assertThat(securityConfig.getString("key-store-type")).isEqualTo("JKS");
        assertThat(securityConfig.getString("trust-store-type")).isEqualTo("JKS");
    }

    @Test
    void getConfigSslValuesWithSpecialCharacters() {
        final String keyStore = "C:\\path with \"quotes\"\\keystore.jks";
        final String keyStorePassword = "pass\"word\\${foo}";
        final String keyPassword = "key\"\\pass";
        final String trustStorePassword = "\"trust\\\"";

        final Configuration configuration = new Configuration();
        configuration.set(SecurityOptions.SSL_INTERNAL_ENABLED, true);
        configuration.set(SecurityOptions.SSL_INTERNAL_KEYSTORE, keyStore);
        configuration.set(SecurityOptions.SSL_INTERNAL_KEYSTORE_PASSWORD, keyStorePassword);
        configuration.set(SecurityOptions.SSL_INTERNAL_KEY_PASSWORD, keyPassword);
        configuration.set(SecurityOptions.SSL_INTERNAL_TRUSTSTORE_PASSWORD, trustStorePassword);

        final Config config =
                PekkoUtils.getConfig(configuration, new HostAndPort("localhost", 31337));
        final Config securityConfig = config.getConfig("pekko.remote.classic.netty.ssl.security");
        assertThat(securityConfig.getString("key-store")).isEqualTo(keyStore);
        assertThat(securityConfig.getString("key-store-password")).isEqualTo(keyStorePassword);
        assertThat(securityConfig.getString("key-password")).isEqualTo(keyPassword);
        assertThat(securityConfig.getString("trust-store-password")).isEqualTo(trustStorePassword);
    }

    @Test
    void getConfigWritesUnsetSslValuesAsNullString() {
        final Config config =
                PekkoUtils.getConfig(new Configuration(), new HostAndPort("localhost", 31337));
        final Config securityConfig = config.getConfig("pekko.remote.classic.netty.ssl.security");
        assertThat(securityConfig.getString("key-store")).isEqualTo("null");
        assertThat(securityConfig.getString("key-store-password")).isEqualTo("null");
        assertThat(securityConfig.getString("key-password")).isEqualTo("null");
        assertThat(securityConfig.getString("trust-store")).isEqualTo("null");
        assertThat(securityConfig.getString("trust-store-password")).isEqualTo("null");
    }

    @Test
    void getConfigTrimsSslAlgorithms() {
        final Configuration configuration = new Configuration();
        configuration.set(SecurityOptions.SSL_ALGORITHMS, "TLS_A, TLS_B ");

        final Config config =
                PekkoUtils.getConfig(configuration, new HostAndPort("localhost", 31337));
        final Config securityConfig = config.getConfig("pekko.remote.classic.netty.ssl.security");
        assertThat(securityConfig.getStringList("enabled-algorithms"))
                .containsExactly("TLS_A", "TLS_B");
    }
}
