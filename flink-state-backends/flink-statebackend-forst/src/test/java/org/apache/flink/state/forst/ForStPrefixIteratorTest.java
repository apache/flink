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

package org.apache.flink.state.forst;

import org.apache.flink.api.common.state.v2.StateIterator;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.util.IOUtils;
import org.apache.flink.util.function.ThrowingRunnable;

import org.forstdb.BlockBasedTableConfig;
import org.forstdb.BloomFilter;
import org.forstdb.ColumnFamilyDescriptor;
import org.forstdb.ColumnFamilyHandle;
import org.forstdb.ColumnFamilyOptions;
import org.forstdb.FlushOptions;
import org.forstdb.Options;
import org.forstdb.ReadOptions;
import org.forstdb.RocksDB;
import org.forstdb.RocksIterator;
import org.forstdb.Slice;
import org.forstdb.Statistics;
import org.forstdb.TickerType;
import org.forstdb.WriteOptions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.flink.state.forst.ForStIterateOperation.CACHE_SIZE_LIMIT;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that the prefix scans of the asynchronous requests stop at the end of their prefix instead
 * of reading on into the deleted entries of the following keys, and tests the bound and the
 * resources of a {@link ForStPrefixIterator} that owns its bound.
 */
class ForStPrefixIteratorTest extends ForStDBOperationTestBase {

    private static final int NEIGHBOR_KEYS = 4;

    private static final int NEIGHBOR_ENTRIES_PER_KEY = 16;

    @TempDir private Path temporaryDirectory;

    /** Counts the internal keys that iterators step over, such as deleted entries. */
    private Statistics statistics;

    private Options options;

    private ForStMapState<Integer, VoidNamespace, String, String> mapState;

    /** The key whose map the tests scan. Its prefix sorts before the prefixes of the neighbors. */
    private int scannedKey;

    /** Opens a database that collects statistics, and deletes the entries of the neighbors. */
    @BeforeEach
    @Override
    public void setUp() throws Exception {
        statistics = new Statistics();
        options = new Options().setCreateIfMissing(true).setStatistics(statistics);
        db = RocksDB.open(options, temporaryDirectory.toString());
        stateRequestHandler = buildMockStateRequestHandler();
        prefixBoundPool = new ForStPrefixBoundPool();

        mapState = buildForStMapState("map");
        final List<Integer> keys = new ArrayList<>();
        for (int i = 0; i <= NEIGHBOR_KEYS; i++) {
            keys.add(i);
        }
        keys.sort((a, b) -> Arrays.compareUnsigned(prefix(a), prefix(b)));
        scannedKey = keys.get(0);

        for (int neighbor : keys.subList(1, keys.size())) {
            for (int i = 0; i < NEIGHBOR_ENTRIES_PER_KEY; i++) {
                db.put(mapState.getColumnFamilyHandle(), entryKey(neighbor, i), new byte[0]);
            }
        }
        for (int neighbor : keys.subList(1, keys.size())) {
            for (int i = 0; i < NEIGHBOR_ENTRIES_PER_KEY; i++) {
                db.delete(mapState.getColumnFamilyHandle(), entryKey(neighbor, i));
            }
        }
    }

    @AfterEach
    @Override
    public void tearDown() {
        super.tearDown();
        IOUtils.closeQuietly(options);
        IOUtils.closeQuietly(statistics);
    }

    @Test
    void testUnboundedScanReadsDeletedEntriesOfNextKeys() throws Exception {
        // The other tests rely on this: a scan without the bound steps over the deleted entries.
        final long skipped =
                internalKeysSkippedBy(
                        () -> {
                            try (RocksIterator iterator =
                                    db.newIterator(mapState.getColumnFamilyHandle())) {
                                iterator.seek(prefix(scannedKey));
                                assertThat(iterator.isValid()).isFalse();
                            }
                        });

        assertThat(skipped).isGreaterThanOrEqualTo(NEIGHBOR_KEYS * NEIGHBOR_ENTRIES_PER_KEY);
    }

    @Test
    void testIsEmptyDoesNotScanDeletedEntriesOfNextKeys() throws Exception {
        final TestAsyncFuture<Boolean> future = new TestAsyncFuture<>();
        final ForStDBGetRequest<Integer, VoidNamespace, String, Boolean> request =
                new ForStDBMapCheckRequest<>(buildContextKey(scannedKey), mapState, future, true);

        assertThat(internalKeysSkippedBy(() -> request.process(db))).isZero();
        assertThat(future.getCompletedResult()).isTrue();
    }

    @Test
    void testClearDoesNotScanDeletedEntriesOfNextKeys() throws Exception {
        putEntries(3);
        final ForStDBBunchPutRequest<Integer, VoidNamespace, String, String> request =
                new ForStDBBunchPutRequest<>(
                        buildContextKey(scannedKey), null, mapState, new TestAsyncFuture<>());

        try (WriteOptions writeOptions = new WriteOptions();
                ForStDBWriteBatchWrapper writeBatch =
                        new ForStDBWriteBatchWrapper(db, writeOptions)) {
            assertThat(internalKeysSkippedBy(() -> request.process(writeBatch, db))).isZero();
            writeBatch.flush();
        }

        for (int i = 0; i < 3; i++) {
            assertThat(db.get(mapState.getColumnFamilyHandle(), entryKey(scannedKey, i))).isNull();
        }
    }

    /**
     * With fewer entries than the cache holds, the scan steps past the last entry while it fills
     * the cache. With exactly as many, it does so after the cache is full.
     */
    @ParameterizedTest
    @ValueSource(ints = {3, CACHE_SIZE_LIMIT})
    void testIterationDoesNotScanDeletedEntriesOfNextKeys(int entries) throws Exception {
        putEntries(entries);
        final TestAsyncFuture<StateIterator<Map.Entry<String, String>>> future =
                new TestAsyncFuture<>();
        final ForStDBMapEntryIterRequest<Integer, VoidNamespace, String, String> request =
                new ForStDBMapEntryIterRequest<>(
                        buildContextKey(scannedKey), mapState, null, null, future);

        assertThat(internalKeysSkippedBy(() -> request.process(db, CACHE_SIZE_LIMIT))).isZero();

        assertThat(userKeys(future.getCompletedResult()))
                .containsExactlyElementsOf(userKeyRange(0, entries));
        // The request found the end of the map and closed its iterator.
        assertThat(request.rocksIterator).isNull();
    }

    @Test
    void testIteratorOfLaterRequestKeepsItsBound() throws Exception {
        final int entriesOfSecondRequest = 3;
        putEntries(CACHE_SIZE_LIMIT + entriesOfSecondRequest);
        final ForStDBMapEntryIterRequest<Integer, VoidNamespace, String, String> firstRequest =
                new ForStDBMapEntryIterRequest<>(
                        buildContextKey(scannedKey), mapState, null, null, new TestAsyncFuture<>());
        firstRequest.process(db, CACHE_SIZE_LIMIT);
        // The first request filled the cache and left its iterator open for the next request.
        assertThat(firstRequest.rocksIterator).isNotNull();

        final TestAsyncFuture<StateIterator<Map.Entry<String, String>>> future =
                new TestAsyncFuture<>();
        final ForStDBMapEntryIterRequest<Integer, VoidNamespace, String, String> secondRequest =
                new ForStDBMapEntryIterRequest<>(
                        buildContextKey(scannedKey),
                        mapState,
                        null,
                        firstRequest.rocksIterator,
                        future);

        assertThat(internalKeysSkippedBy(() -> secondRequest.process(db, CACHE_SIZE_LIMIT)))
                .isZero();
        assertThat(userKeys(future.getCompletedResult()))
                .containsExactlyElementsOf(
                        userKeyRange(CACHE_SIZE_LIMIT, CACHE_SIZE_LIMIT + entriesOfSecondRequest));
        assertThat(secondRequest.rocksIterator).isNull();
    }

    @Test
    void testIteratorStopsAtTheEndOfThePrefix() throws Exception {
        final ColumnFamilyHandle columnFamily = createColumnFamilyHandle("bounded");
        db.put(columnFamily, new byte[] {1, 2}, new byte[0]);
        db.put(columnFamily, new byte[] {1, 2, 0}, new byte[0]);
        db.put(columnFamily, new byte[] {1, 3}, new byte[0]);

        try (ForStPrefixIterator iterator =
                ForStPrefixIterator.create(db, columnFamily, new byte[] {1, 2})) {
            iterator.seek(new byte[] {1, 2});
            assertThat(iterator.key()).isEqualTo(new byte[] {1, 2});
            iterator.next();
            assertThat(iterator.key()).isEqualTo(new byte[] {1, 2, 0});
            iterator.next();
            assertThat(iterator.isValid()).isFalse();
        }
    }

    /**
     * The bound of the prefix is shorter than the configured prefix extractor, so the scan covers
     * several extracted prefixes. Only auto-prefix mode keeps the iterator from consulting the
     * prefix Bloom filter of a file for such a scan. The filter lookup is what the test can
     * observe: whether a consulted filter also hides keys depends on the layout of the files.
     */
    @Test
    void testIteratorDoesNotUsePrefixBloomFilterForIncompatibleBound() throws Exception {
        try (BloomFilter filter = new BloomFilter(10);
                ColumnFamilyOptions columnFamilyOptions =
                        new ColumnFamilyOptions()
                                .useFixedLengthPrefixExtractor(2)
                                .setTableFormatConfig(
                                        new BlockBasedTableConfig()
                                                .setFilterPolicy(filter)
                                                .setWholeKeyFiltering(false)
                                                .setCacheIndexAndFilterBlocks(true));
                ColumnFamilyHandle columnFamily =
                        db.createColumnFamily(
                                new ColumnFamilyDescriptor(
                                        "extractor".getBytes(StandardCharsets.UTF_8),
                                        columnFamilyOptions));
                FlushOptions flushOptions = new FlushOptions().setWaitForFlush(true)) {
            db.put(columnFamily, new byte[] {0, 0, 0}, new byte[0]);
            db.put(columnFamily, new byte[] {2, 0, 0}, new byte[0]);
            db.flush(flushOptions, columnFamily);
            final byte[] prefix = new byte[] {0, (byte) 0xFF};

            final long filterLookupsBefore = filterLookups();
            try (ForStPrefixIterator iterator =
                    ForStPrefixIterator.create(db, columnFamily, prefix)) {
                iterator.seek(prefix);
                assertThat(iterator.isValid()).isFalse();
            }

            assertThat(filterLookups() - filterLookupsBefore).isZero();
        }
    }

    @Test
    void testPrefixWithoutUpperBound() throws Exception {
        final ColumnFamilyHandle columnFamily = createColumnFamilyHandle("unbounded");
        final byte[] prefix = new byte[] {(byte) 0xFF, (byte) 0xFF};
        final byte[] key = new byte[] {(byte) 0xFF, (byte) 0xFF, 7};
        db.put(columnFamily, key, new byte[0]);

        try (ForStPrefixIterator iterator = ForStPrefixIterator.create(db, columnFamily, prefix)) {
            iterator.seek(prefix);
            assertThat(iterator.key()).isEqualTo(key);
            iterator.next();
            assertThat(iterator.isValid()).isFalse();
        }
    }

    @Test
    void testCloseReleasesTheIteratorAndItsBound() {
        final TrackingSlice upperBound = new TrackingSlice(new byte[] {1});
        final ReadOptions readOptions =
                ForStOperationUtils.createForPrefixBoundedIterators(upperBound);
        final RocksIterator nativeIterator =
                db.newIterator(mapState.getColumnFamilyHandle(), readOptions);
        final ForStPrefixIterator iterator =
                new ForStPrefixIterator(nativeIterator, readOptions, upperBound);

        iterator.close();

        assertThat(nativeIterator.isOwningHandle()).isFalse();
        assertThat(readOptions.isOwningHandle()).isFalse();
        assertThat(upperBound.isClosed()).isTrue();
    }

    private long filterLookups() {
        return statistics.getTickerCount(TickerType.BLOCK_CACHE_FILTER_HIT)
                + statistics.getTickerCount(TickerType.BLOCK_CACHE_FILTER_MISS);
    }

    private static List<String> userKeys(StateIterator<Map.Entry<String, String>> iterator) {
        final List<String> userKeys = new ArrayList<>();
        iterator.onNext(
                entry -> {
                    userKeys.add(entry.getKey());
                });
        return userKeys;
    }

    private void putEntries(int entries) throws Exception {
        for (int i = 0; i < entries; i++) {
            db.put(
                    mapState.getColumnFamilyHandle(),
                    entryKey(scannedKey, i),
                    mapState.serializeValue("value-" + i));
        }
    }

    /** Returns the serialized key group, key and namespace, which all entries of a map share. */
    private byte[] prefix(int key) {
        try {
            return mapState.serializeKey(buildContextKey(key));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private byte[] entryKey(int key, int userKey) throws IOException {
        final ContextKey<Integer, VoidNamespace> entryKey = buildContextKey(key);
        entryKey.setUserKey(userKey(userKey));
        return mapState.serializeKey(entryKey);
    }

    private static String userKey(int userKey) {
        return String.format("user-key-%04d", userKey);
    }

    /** Returns the user keys from {@code from} to {@code to}, exclusive, in their stored order. */
    private static List<String> userKeyRange(int from, int to) {
        return IntStream.range(from, to)
                .mapToObj(ForStPrefixIteratorTest::userKey)
                .collect(Collectors.toList());
    }

    /**
     * Returns how many internal keys the iterators of {@code scan} stepped over. An iterator
     * reports them when it is closed, so {@code scan} must close its iterators.
     */
    private long internalKeysSkippedBy(ThrowingRunnable<Exception> scan) throws Exception {
        final long before = statistics.getTickerCount(TickerType.NUMBER_ITER_SKIP);
        scan.run();
        return statistics.getTickerCount(TickerType.NUMBER_ITER_SKIP) - before;
    }

    /** Exposes whether the slice is closed, which {@link Slice} keeps protected. */
    private static final class TrackingSlice extends Slice {

        private TrackingSlice(byte[] data) {
            super(data);
        }

        private boolean isClosed() {
            return !isOwningHandle();
        }
    }
}
