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

package org.apache.flink.state.forst.sync;

import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeutils.base.IntSerializer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.operators.testutils.MockEnvironment;
import org.apache.flink.state.forst.ForStOptions;
import org.apache.flink.state.forst.ForStStateBackend;
import org.apache.flink.state.forst.ForStStateTestBase;
import org.apache.flink.state.forst.ForStTestUtils;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.IOUtils;

import org.forstdb.ColumnFamilyHandle;
import org.forstdb.FlushOptions;
import org.forstdb.MutableColumnFamilyOptions;
import org.forstdb.ReadOptions;
import org.forstdb.RocksDBException;
import org.forstdb.TableProperties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.flink.state.forst.sync.ForStSyncMapState.ITERATOR_CACHE_SIZE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests iteration and prefix isolation of the map state of the sync ForSt backend. */
class ForStSyncMapStateTest {

    // Two cache loads plus one entry: a fully refilled cache followed by a partial refill.
    private static final int MAP_ENTRIES = 2 * ITERATOR_CACHE_SIZE + 1;

    // A deleted entry can leave both its value and a tombstone.
    // Allow both records per entry, plus one extra skip.
    private static final int SKIPPABLE_INTERNAL_KEY_LIMIT = 2 * MAP_ENTRIES + 1;

    // An unbounded seek into the neighboring map must exceed the skip limit.
    private static final int NEIGHBOR_TOMBSTONES = SKIPPABLE_INTERNAL_KEY_LIMIT + 1;
    private static final MapStateDescriptor<Integer, Integer> STATE_DESCRIPTOR =
            new MapStateDescriptor<>("map", IntSerializer.INSTANCE, IntSerializer.INSTANCE);

    @TempDir private Path temporaryDirectory;

    private MockEnvironment environment;
    private ForStSyncKeyedStateBackend<Integer> backend;
    private ColumnFamilyHandle columnFamily;

    @BeforeEach
    void setUp() throws Exception {
        final Configuration configuration = new Configuration();
        configuration.set(ForStOptions.PRIMARY_DIRECTORY, temporaryDirectory.toUri().toString());
        environment = ForStStateTestBase.getMockEnvironment(temporaryDirectory.toFile());
        // One key group, so that all keys of the tests are neighbors.
        backend =
                ForStTestUtils.createSyncKeyedStateBackend(
                        new ForStStateBackend().configure(configuration, null),
                        environment,
                        IntSerializer.INSTANCE,
                        Collections.emptyList());
        columnFamily = ((AbstractForStSyncState<?, ?, ?>) mapState(0, 0)).columnFamily;
        backend.db.setOptions(
                columnFamily,
                MutableColumnFamilyOptions.builder().setDisableAutoCompactions(true).build());
        // Allow the entire map to be deleted, but fail if a seek scans the neighbor's tombstones.
        // This must happen before the first scan, because the iterator factory caches the options.
        backend.getReadOptions().setMaxSkippableInternalKeys(SKIPPABLE_INTERNAL_KEY_LIMIT);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (backend != null) {
            IOUtils.closeQuietly(backend);
            backend.dispose();
        }
        if (environment != null) {
            // Stops the threads of the I/O manager and deletes its temporary directories.
            environment.close();
        }
    }

    @Test
    void testScanThroughNeighborTombstonesExceedsSkipLimit() throws Exception {
        createNeighborTombstones();
        // All keys belong to key group zero, so this range includes the deleted neighbor.
        final byte[] keyGroupPrefix = new byte[] {0};
        final ForStPrefixBoundedIteratorFactory factory = backend.getPrefixBoundedIteratorFactory();

        // The cached options of the factory carry the skip limit of setUp, and a scan through the
        // neighbor's tombstones exceeds it. The other tests rely on both.
        try (ForStIteratorWrapper iterator =
                factory.newIterator(backend.db, columnFamily, keyGroupPrefix)) {
            assertThat(factory.isReusedBoundInUse()).isTrue();
            iterator.seekToFirst();
            assertThatThrownBy(iterator::status)
                    .isInstanceOf(FlinkRuntimeException.class)
                    .hasRootCauseInstanceOf(RocksDBException.class)
                    .hasRootCauseMessage("Too many internal keys skipped.");
        }
    }

    @Test
    void testDisposeClosesTheIteratorFactory() throws Exception {
        assertThat(mapState(0, 0).isEmpty()).isTrue();
        final ReadOptions reusedOptions =
                backend.getPrefixBoundedIteratorFactory().getReusedReadOptions();
        assertThat(reusedOptions).isNotNull();

        backend.dispose();

        assertThat(reusedOptions.isOwningHandle()).isFalse();
    }

    @ParameterizedTest
    @EnumSource(EmptyMapOperation.class)
    void testEmptyMapDoesNotScanDeletedEntriesOfNextKey(EmptyMapOperation operation)
            throws Exception {
        createNeighborTombstones();
        final MapState<Integer, Integer> state = mapState(0, 0);
        // No scan has run yet, so only the operation below can make the factory allocate its slice.
        assertThat(backend.getPrefixBoundedIteratorFactory().getReusedBoundSlice()).isNull();

        switch (operation) {
            case ENTRIES:
                assertThat(state.entries()).isEmpty();
                break;
            case IS_EMPTY:
                assertThat(state.isEmpty()).isTrue();
                break;
            case CLEAR:
                state.clear();
                break;
            default:
                throw new IllegalArgumentException("Unknown map operation: " + operation);
        }

        assertThat(backend.getPrefixBoundedIteratorFactory().getReusedBoundSlice()).isNotNull();
        assertNeighborPreserved();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testIteratorCacheReloadDoesNotScanDeletedEntriesOfNextKey(boolean removeEntries)
            throws Exception {
        createNeighborTombstones();
        final MapState<Integer, Integer> state = mapState(0, 0);
        populateMap(state);

        final List<Integer> keys = new ArrayList<>();
        final Iterator<Map.Entry<Integer, Integer>> iterator = state.iterator();
        while (iterator.hasNext()) {
            final Map.Entry<Integer, Integer> entry = iterator.next();
            keys.add(entry.getKey());
            assertThat(entry.getValue()).isEqualTo(entry.getKey());
            if (removeEntries) {
                iterator.remove();
            }
        }

        assertThat(keys)
                .containsExactlyElementsOf(
                        IntStream.range(0, MAP_ENTRIES).boxed().collect(Collectors.toList()));
        assertThat(state.isEmpty()).isEqualTo(removeEntries);
        assertNeighborPreserved();
    }

    @Test
    void testClearDoesNotScanDeletedEntriesOfNextKey() throws Exception {
        createNeighborTombstones();
        final MapState<Integer, Integer> state = mapState(0, 0);
        populateMap(state);

        state.clear();

        assertThat(state.isEmpty()).isTrue();
        assertNeighborPreserved();
    }

    /** Isolates the validity guard without requiring prefix bounds or neighboring tombstones. */
    @Test
    void testIteratorCacheReloadDoesNotAdvanceAfterExhaustedSeek() throws Exception {
        assertIteratorAssertionsEnabled();
        final MapState<Integer, Integer> state = mapState(0, 0);

        // One entry beyond the cache ensures that exhaustion requires another seek.
        for (int i = 0; i <= ITERATOR_CACHE_SIZE; i++) {
            state.put(i, i);
        }
        final Iterator<Map.Entry<Integer, Integer>> iterator = state.iterator();
        for (int i = 0; i < ITERATOR_CACHE_SIZE; i++) {
            assertThat(iterator.next().getKey()).isEqualTo(i);
        }

        // MapState.remove() leaves the cached entry's 'deleted' flag false. Remove both the
        // resume entry and the only later entry so the refill seek is exhausted.
        state.remove(ITERATOR_CACHE_SIZE - 1);
        state.remove(ITERATOR_CACHE_SIZE);

        assertThat(iterator).isExhausted();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testIteratorCacheReloadAfterEntriesWereRemoved(boolean removeLastReturnedEntry)
            throws Exception {
        assertIteratorAssertionsEnabled();
        createNeighborTombstones();
        final MapState<Integer, Integer> state = mapState(0, 0);
        populateMap(state);
        final Iterator<Map.Entry<Integer, Integer>> iterator = state.iterator();
        for (int i = 0; i < ITERATOR_CACHE_SIZE; i++) {
            assertThat(iterator.next().getKey()).isEqualTo(i);
        }

        // Removing the last returned entry exhausts the resumed seek at the prefix bound.
        // Keeping it exercises the valid seek followed by an advance to the bound.
        final int firstRemovedKey =
                removeLastReturnedEntry ? ITERATOR_CACHE_SIZE - 1 : ITERATOR_CACHE_SIZE;
        for (int i = firstRemovedKey; i < MAP_ENTRIES; i++) {
            state.remove(i);
        }

        assertThat(iterator).isExhausted();
        assertNeighborPreserved();
    }

    private static void assertIteratorAssertionsEnabled() {
        assertThat(ForStIteratorWrapper.class.desiredAssertionStatus())
                .as("This test requires Java assertions for ForStIteratorWrapper")
                .isTrue();
    }

    private void createNeighborTombstones() throws Exception {
        final MapState<Integer, Integer> neighbor = mapState(1, 0);
        for (int i = 0; i < NEIGHBOR_TOMBSTONES; i++) {
            neighbor.put(i, i);
        }
        flush();
        for (int i = 0; i < NEIGHBOR_TOMBSTONES; i++) {
            neighbor.remove(i);
        }
        flush();

        assertThat(
                        backend.db.getPropertiesOfAllTables(columnFamily).values().stream()
                                .mapToLong(TableProperties::getNumDeletions)
                                .sum())
                .isEqualTo(NEIGHBOR_TOMBSTONES);
        mapState(2, 0).put(NEIGHBOR_TOMBSTONES, NEIGHBOR_TOMBSTONES);
    }

    private void populateMap(MapState<Integer, Integer> state) throws Exception {
        for (int i = 0; i < MAP_ENTRIES; i++) {
            state.put(i, i);
        }
    }

    private void assertNeighborPreserved() throws Exception {
        assertThat(mapState(2, 0).get(NEIGHBOR_TOMBSTONES)).isEqualTo(NEIGHBOR_TOMBSTONES);
    }

    private MapState<Integer, Integer> mapState(int key, int namespace) throws Exception {
        backend.setCurrentKey(key);
        return backend.getPartitionedState(namespace, IntSerializer.INSTANCE, STATE_DESCRIPTOR);
    }

    private void flush() throws Exception {
        try (FlushOptions options = new FlushOptions().setWaitForFlush(true)) {
            backend.db.flush(options, columnFamily);
        }
    }

    private enum EmptyMapOperation {
        ENTRIES,
        IS_EMPTY,
        CLEAR
    }
}
