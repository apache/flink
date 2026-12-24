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

package org.apache.flink.state.rocksdb;

import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.CheckpointStorage;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.runtime.state.storage.FileSystemCheckpointStorage;
import org.apache.flink.runtime.state.ttl.MockTtlTimeProvider;
import org.apache.flink.runtime.state.ttl.StateBackendTestContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that the periodic compaction time of {@link
 * StateTtlConfig.Builder#cleanupInRocksdbCompactFilter(long, Duration)} reaches the column family
 * of the state, and that the backend-wide settings are kept when it is not set.
 */
class RocksDBTtlPeriodicCompactionTest {

    private static final long ROCKSDB_DEFAULT_WITH_COMPACTION_FILTER =
            Duration.ofDays(30).getSeconds();

    @TempDir private Path tempDir;

    private final MockTtlTimeProvider timeProvider = new MockTtlTimeProvider();

    @Nullable private StateBackendTestContext context;

    @AfterEach
    void tearDown() {
        if (context != null && context.getKeyedStateBackend() != null) {
            context.getKeyedStateBackend().dispose();
        }
        context = null;
    }

    @ParameterizedTest(name = "restore = {0}")
    @ValueSource(booleans = {false, true})
    void testPeriodicCompactionTimeFromTtlConfigIsApplied(boolean restore) throws Exception {
        StateTtlConfig ttlConfig = ttlConfig(Duration.ofDays(3));

        assertThat(periodicCompactionSecondsAfterRegistration(ttlConfig, null, restore))
                .isEqualTo(Duration.ofDays(3).getSeconds());
    }

    @ParameterizedTest(name = "restore = {0}")
    @ValueSource(booleans = {false, true})
    void testZeroPeriodicCompactionTimeTurnsItOff(boolean restore) throws Exception {
        StateTtlConfig ttlConfig = ttlConfig(Duration.ZERO);

        assertThat(periodicCompactionSecondsAfterRegistration(ttlConfig, null, restore))
                .isEqualTo(0L);
    }

    @Test
    void testPeriodicCompactionTimeFromTtlConfigOverridesConfigOption() throws Exception {
        Configuration config = new Configuration();
        config.set(
                RocksDBConfigurableOptions.COMPACT_FILTER_PERIODIC_COMPACTION_TIME,
                Duration.ofDays(1));
        createBackend(config, null);

        assertThat(registerAndReadPeriodicCompactionSeconds(ttlConfig(Duration.ofDays(3)), false))
                .isEqualTo(Duration.ofDays(3).getSeconds());
    }

    @Test
    void testPeriodicCompactionTimeFromTtlConfigOverridesOptionsFactory() throws Exception {
        createBackend(
                new Configuration(), new PeriodicCompactionOptionsFactory(Duration.ofDays(1)));

        assertThat(registerAndReadPeriodicCompactionSeconds(ttlConfig(Duration.ofDays(3)), false))
                .isEqualTo(Duration.ofDays(3).getSeconds());
    }

    @Test
    void testPeriodicCompactionTimeIsAppliedPerState() throws Exception {
        createBackend(new Configuration(), null);
        context.createAndRestoreKeyedStateBackend(null);

        createState("state-a", ttlConfig(Duration.ofDays(3)));
        createState("state-b", ttlConfig(Duration.ofHours(1)));

        assertThat(readPeriodicCompactionSeconds("state-a"))
                .isEqualTo(Duration.ofDays(3).getSeconds());
        assertThat(readPeriodicCompactionSeconds("state-b"))
                .isEqualTo(Duration.ofHours(1).getSeconds());
    }

    @ParameterizedTest(name = "restore = {0}")
    @ValueSource(booleans = {false, true})
    void testConfigOptionIsKeptIfTtlConfigDoesNotSetPeriodicCompactionTime(boolean restore)
            throws Exception {
        Configuration config = new Configuration();
        config.set(
                RocksDBConfigurableOptions.COMPACT_FILTER_PERIODIC_COMPACTION_TIME,
                Duration.ofDays(1));

        for (StateTtlConfig ttlConfig : ttlConfigsWithoutPeriodicCompactionTime()) {
            createBackend(config, null);
            assertThat(registerAndReadPeriodicCompactionSeconds(ttlConfig, restore))
                    .isEqualTo(Duration.ofDays(1).getSeconds());
            tearDown();
        }
    }

    @ParameterizedTest(name = "restore = {0}")
    @ValueSource(booleans = {false, true})
    void testOptionsFactoryIsKeptIfTtlConfigDoesNotSetPeriodicCompactionTime(boolean restore)
            throws Exception {
        for (StateTtlConfig ttlConfig : ttlConfigsWithoutPeriodicCompactionTime()) {
            createBackend(
                    new Configuration(), new PeriodicCompactionOptionsFactory(Duration.ofDays(1)));
            assertThat(registerAndReadPeriodicCompactionSeconds(ttlConfig, restore))
                    .isEqualTo(Duration.ofDays(1).getSeconds());
            tearDown();
        }
    }

    @Test
    void testDefaultIsKeptIfNothingIsConfigured() throws Exception {
        for (StateTtlConfig ttlConfig : ttlConfigsWithoutPeriodicCompactionTime()) {
            createBackend(new Configuration(), null);
            assertThat(registerAndReadPeriodicCompactionSeconds(ttlConfig, false))
                    .isEqualTo(ROCKSDB_DEFAULT_WITH_COMPACTION_FILTER);
            tearDown();
        }
    }

    private static StateTtlConfig ttlConfig(Duration periodicCompactionTime) {
        return StateTtlConfig.newBuilder(Duration.ofDays(1))
                .cleanupInRocksdbCompactFilter(1000, periodicCompactionTime)
                .build();
    }

    /** TTL configs which leave the periodic compaction time to the backend. */
    private static Collection<StateTtlConfig> ttlConfigsWithoutPeriodicCompactionTime() {
        return List.of(
                // default background cleanup
                StateTtlConfig.newBuilder(Duration.ofDays(1)).build(),
                StateTtlConfig.newBuilder(Duration.ofDays(1))
                        .cleanupInRocksdbCompactFilter(1000)
                        .build());
    }

    private long periodicCompactionSecondsAfterRegistration(
            StateTtlConfig ttlConfig,
            @Nullable RocksDBOptionsFactory optionsFactory,
            boolean restore)
            throws Exception {
        createBackend(new Configuration(), optionsFactory);
        return registerAndReadPeriodicCompactionSeconds(ttlConfig, restore);
    }

    private long registerAndReadPeriodicCompactionSeconds(StateTtlConfig ttlConfig, boolean restore)
            throws Exception {
        context.createAndRestoreKeyedStateBackend(null);
        ValueState<String> state = createState("ttl-state", ttlConfig);
        if (restore) {
            context.setCurrentKey("key");
            state.update("value");
            KeyedStateHandle snapshot = context.takeSnapshot();
            context.createAndRestoreKeyedStateBackend(snapshot);
            createState("ttl-state", ttlConfig);
        }
        return readPeriodicCompactionSeconds("ttl-state");
    }

    private ValueState<String> createState(String name, StateTtlConfig ttlConfig) throws Exception {
        ValueStateDescriptor<String> descriptor =
                new ValueStateDescriptor<>(name, StringSerializer.INSTANCE);
        descriptor.enableTimeToLive(ttlConfig);
        return context.createState(descriptor, "namespace");
    }

    private void createBackend(Configuration config, @Nullable RocksDBOptionsFactory optionsFactory)
            throws IOException {
        File dbStorage = Files.createTempDirectory(tempDir, "db").toFile();
        String checkpointDir = Files.createTempDirectory(tempDir, "cp").toUri().toString();
        context =
                new StateBackendTestContext(timeProvider) {
                    @Override
                    protected StateBackend createStateBackend() {
                        EmbeddedRocksDBStateBackend backend =
                                new EmbeddedRocksDBStateBackend(true)
                                        .configure(
                                                config,
                                                Thread.currentThread().getContextClassLoader());
                        backend.setDbStoragePath(dbStorage.getAbsolutePath());
                        if (optionsFactory != null) {
                            backend.setRocksDBOptions(optionsFactory);
                        }
                        return backend;
                    }

                    @Override
                    protected CheckpointStorage createCheckpointStorage() {
                        return new FileSystemCheckpointStorage(checkpointDir);
                    }
                };
    }

    /**
     * Reads the value RocksDB uses for the column family from the latest OPTIONS file, which
     * RocksDB rewrites whenever a column family is created or its options are changed.
     */
    private long readPeriodicCompactionSeconds(String columnFamily) throws IOException {
        RocksDBKeyedStateBackend<String> backend = context.getKeyedStateBackend();
        Path dbPath =
                RocksDBKeyedStateBackendBuilder.getInstanceRocksDBPath(
                                backend.getInstanceBasePath())
                        .toPath();
        Path latestOptionsFile;
        try (Stream<Path> files = Files.list(dbPath)) {
            latestOptionsFile =
                    files.filter(p -> p.getFileName().toString().startsWith("OPTIONS-"))
                            .max(
                                    Comparator.comparingLong(
                                            p ->
                                                    Long.parseLong(
                                                            p.getFileName()
                                                                    .toString()
                                                                    .substring(8))))
                            .orElseThrow(() -> new AssertionError("No OPTIONS file"));
        }
        String section = "[CFOptions \"" + columnFamily + "\"]";
        boolean inSection = false;
        for (String line : Files.readAllLines(latestOptionsFile)) {
            String trimmed = line.trim();
            if (trimmed.startsWith("[")) {
                inSection = trimmed.equals(section);
            } else if (inSection && trimmed.startsWith("periodic_compaction_seconds=")) {
                return Long.parseLong(trimmed.substring(trimmed.indexOf('=') + 1));
            }
        }
        throw new AssertionError(
                "No periodic_compaction_seconds for "
                        + columnFamily
                        + " in "
                        + latestOptionsFile
                        + ": "
                        + Files.readAllLines(latestOptionsFile).stream()
                                .filter(l -> l.startsWith("["))
                                .collect(Collectors.toList()));
    }

    private static class PeriodicCompactionOptionsFactory implements RocksDBOptionsFactory {
        private static final long serialVersionUID = 1L;

        private final Duration periodicCompactionTime;

        PeriodicCompactionOptionsFactory(Duration periodicCompactionTime) {
            this.periodicCompactionTime = periodicCompactionTime;
        }

        @Override
        public DBOptions createDBOptions(
                DBOptions currentOptions, Collection<AutoCloseable> handlesToClose) {
            return currentOptions;
        }

        @Override
        public ColumnFamilyOptions createColumnOptions(
                ColumnFamilyOptions currentOptions, Collection<AutoCloseable> handlesToClose) {
            return currentOptions.setPeriodicCompactionSeconds(periodicCompactionTime.getSeconds());
        }
    }
}
