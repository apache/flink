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

import org.apache.flink.state.forst.ForStExtension;
import org.apache.flink.state.forst.ForStOperationUtils;
import org.apache.flink.util.FlinkRuntimeException;

import org.forstdb.BlockBasedTableConfig;
import org.forstdb.BloomFilter;
import org.forstdb.ColumnFamilyDescriptor;
import org.forstdb.ColumnFamilyHandle;
import org.forstdb.ColumnFamilyOptions;
import org.forstdb.DirectSlice;
import org.forstdb.FlushOptions;
import org.forstdb.ReadOptions;
import org.forstdb.RocksDB;
import org.forstdb.RocksDBException;
import org.forstdb.RocksIterator;
import org.forstdb.Slice;
import org.forstdb.Snapshot;
import org.forstdb.Statistics;
import org.forstdb.TickerType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for prefix bounds and resource ownership of the iterators of the sync ForSt backend. */
class ForStPrefixBoundedIteratorTest {

    @RegisterExtension final ForStExtension forStExtension = new ForStExtension(true);

    private ReadOptions defaultReadOptions;

    @BeforeEach
    void setUp() {
        defaultReadOptions = new ReadOptions();
    }

    @AfterEach
    void tearDown() {
        defaultReadOptions.close();
    }

    @ParameterizedTest
    @MethodSource("prefixEnds")
    void testPrefixEnd(byte[] prefix, byte[] expectedEnd) {
        assertThat(ForStOperationUtils.getPrefixEnd(prefix)).isEqualTo(expectedEnd);
    }

    private static Stream<Arguments> prefixEnds() {
        return Stream.of(
                Arguments.of(bytes(0x12, 0x34), bytes(0x12, 0x35)),
                Arguments.of(bytes(0x12, 0x7F), bytes(0x12, 0x80)),
                Arguments.of(bytes(0x12, 0xFF, 0xFF), bytes(0x13)),
                Arguments.of(bytes(0), bytes(1)),
                Arguments.of(bytes(1), bytes(2)),
                // The successor of 0x7F is 0x80 under unsigned ordering.
                Arguments.of(bytes(127), bytes(128)),
                // The incremented byte may itself become 0xFF.
                Arguments.of(bytes(254), bytes(255)),
                Arguments.of(bytes(0x12, 0xFE, 0xFF), bytes(0x12, 0xFF)),
                // Trailing 0xFF bytes are dropped before the increment.
                Arguments.of(bytes(1, 255, 255), bytes(2)),
                Arguments.of(bytes(1, 255, 0), bytes(1, 255, 1)),
                // No finite bound exists for all-0xFF or empty prefixes.
                Arguments.of(bytes(255), null),
                Arguments.of(bytes(255, 255), null),
                Arguments.of(bytes(), null));
    }

    @ParameterizedTest
    @MethodSource("prefixRanges")
    void testPrefixRange(byte[] prefix, byte[][] keys, byte[][] expectedKeys)
            throws RocksDBException {
        putKeys(keys);

        try (ForStIteratorWrapper iterator = createIterator(defaultReadOptions, prefix)) {
            assertKeys(iterator, prefix, expectedKeys);
        }

        try (ForStPrefixBoundedIteratorFactory factory =
                        new ForStPrefixBoundedIteratorFactory(defaultReadOptions);
                ForStIteratorWrapper iterator = createIterator(factory, prefix)) {
            assertKeys(iterator, prefix, expectedKeys);
        }
    }

    private static Stream<Arguments> prefixRanges() {
        return Stream.of(
                Arguments.of(
                        bytes(1),
                        new byte[][] {bytes(0), bytes(1), bytes(1, 0), bytes(1, 255), bytes(2)},
                        new byte[][] {bytes(1), bytes(1, 0), bytes(1, 255)}),
                Arguments.of(
                        bytes(1, 255, 255),
                        new byte[][] {
                            bytes(1, 255, 254), bytes(1, 255, 255), bytes(1, 255, 255, 0), bytes(2)
                        },
                        new byte[][] {bytes(1, 255, 255), bytes(1, 255, 255, 0)}),
                Arguments.of(
                        bytes(127),
                        new byte[][] {bytes(126), bytes(127), bytes(127, 255), bytes(128)},
                        new byte[][] {bytes(127), bytes(127, 255)}),
                Arguments.of(
                        bytes(255, 255),
                        new byte[][] {
                            bytes(255, 254),
                            bytes(255, 255),
                            bytes(255, 255, 0),
                            bytes(255, 255, 255)
                        },
                        new byte[][] {bytes(255, 255), bytes(255, 255, 0), bytes(255, 255, 255)}),
                Arguments.of(
                        bytes(),
                        new byte[][] {bytes(), bytes(0), bytes(127), bytes(128), bytes(255)},
                        new byte[][] {bytes(), bytes(0), bytes(127), bytes(128), bytes(255)}));
    }

    @Test
    void testConcurrentIteratorsDoNotModifyOrCloseSharedOptions() throws RocksDBException {
        putKeys(bytes(1, 0), bytes(2, 0), bytes(3, 0));
        final ReadOptions sharedOptions = defaultReadOptions;
        sharedOptions.setFillCache(false);

        try (ForStIteratorWrapper second = createIterator(sharedOptions, bytes(2))) {
            try (ForStIteratorWrapper first = createIterator(sharedOptions, bytes(1))) {
                assertKeys(first, bytes(1), bytes(1, 0));
                assertThat(sharedOptions.iterateUpperBound()).isNull();
                assertThat(sharedOptions.fillCache()).isFalse();
            }

            assertKeys(second, bytes(2), bytes(2, 0));
        }

        assertThat(sharedOptions.isOwningHandle()).isTrue();
        try (ForStIteratorWrapper iterator =
                ForStOperationUtils.getForStIterator(
                        forStExtension.getDB(),
                        forStExtension.getDefaultColumnFamily(),
                        sharedOptions)) {
            assertKeys(iterator, bytes(), bytes(1, 0), bytes(2, 0), bytes(3, 0));
        }
    }

    @Test
    void testFactoryIteratorsKeepTheirOwnBounds() throws RocksDBException {
        final RocksDB db = forStExtension.getDB();
        // ForSt opens the files of an iterator lazily. With several files, the iterator still
        // opens some of them after the factory has replaced the bound for a later iterator.
        try (FlushOptions flushOptions = new FlushOptions().setWaitForFlush(true)) {
            for (int file = 0; file < 3; file++) {
                putKeys(bytes(1, file), bytes(2, file), bytes(3, file));
                db.flush(flushOptions, forStExtension.getDefaultColumnFamily());
            }
        }

        try (ForStPrefixBoundedIteratorFactory factory =
                        new ForStPrefixBoundedIteratorFactory(defaultReadOptions);
                ForStIteratorWrapper iterator = createIterator(factory, bytes(2))) {
            // A later iterator with a smaller bound must not cut this one short, also after the
            // later iterator has released its bound.
            try (ForStIteratorWrapper smallerBound = createIterator(factory, bytes(1))) {
                assertKeys(smallerBound, bytes(1), bytes(1, 0), bytes(1, 1), bytes(1, 2));
            }
            assertKeys(iterator, bytes(2), bytes(2, 0), bytes(2, 1), bytes(2, 2));

            // A later iterator with a larger bound must not let this one run past its prefix.
            try (ForStIteratorWrapper largerBound = createIterator(factory, bytes(3))) {
                assertKeys(iterator, bytes(2), bytes(2, 0), bytes(2, 1), bytes(2, 2));
                assertKeys(largerBound, bytes(3), bytes(3, 0), bytes(3, 1), bytes(3, 2));
            }
        }
    }

    @Test
    void testFactoryReusesBoundAfterIteratorIsClosed() throws RocksDBException {
        putKeys(bytes(1, 0), bytes(2, 0), bytes(2, 0, 0), bytes(2, 1), bytes(3, 0));

        final ReadOptions reusedOptions;
        try (ForStPrefixBoundedIteratorFactory factory =
                new ForStPrefixBoundedIteratorFactory(defaultReadOptions)) {
            assertReusedBoundKeys(factory, bytes(1), bytes(1, 0));
            final DirectSlice first = factory.getReusedBoundSlice();
            reusedOptions = factory.getReusedReadOptions();
            assertThat(first).isNotNull();
            assertThat(reusedOptions).isNotNull();
            // The factory closes the options, not the iterator. Checked before the next scan,
            // which would otherwise pass freed native options to ForSt.
            assertThat(reusedOptions.isOwningHandle()).isTrue();
            assertReusedBoundKeys(factory, bytes(2, 0), bytes(2, 0), bytes(2, 0, 0));
            assertReusedBoundKeys(factory, bytes(2), bytes(2, 0), bytes(2, 0, 0), bytes(2, 1));
            assertReusedBoundKeys(factory, bytes(3), bytes(3, 0));
            assertThat(factory.getReusedBoundSlice())
                    .withFailMessage("Expected sequential scans to reuse the same slice")
                    .isSameAs(first);
            assertThat(factory.getReusedReadOptions())
                    .withFailMessage("Expected sequential scans to reuse the same read options")
                    .isSameAs(reusedOptions);
        }

        assertThat(reusedOptions.isOwningHandle()).isFalse();
    }

    private void assertReusedBoundKeys(
            ForStPrefixBoundedIteratorFactory factory, byte[] prefix, byte[]... expectedKeys) {
        try (ForStIteratorWrapper iterator = createIterator(factory, prefix)) {
            assertThat(factory.isReusedBoundInUse()).isTrue();
            assertKeys(iterator, prefix, expectedKeys);
        }
        assertThat(factory.isReusedBoundInUse()).isFalse();
    }

    @Test
    void testClosingAnIteratorTwiceDoesNotReleaseTheBoundOfAnotherIterator()
            throws RocksDBException {
        putKeys(bytes(1, 0), bytes(2, 0), bytes(3, 0), bytes(4, 0));

        try (ForStPrefixBoundedIteratorFactory factory =
                new ForStPrefixBoundedIteratorFactory(defaultReadOptions)) {
            final ForStIteratorWrapper closedTwice = createIterator(factory, bytes(1));
            closedTwice.close();

            try (ForStIteratorWrapper iterator = createIterator(factory, bytes(2))) {
                closedTwice.close();
                assertThat(factory.isReusedBoundInUse()).isTrue();

                // If the buffer were free, this iterator would overwrite the bound in it.
                try (ForStIteratorWrapper later = createIterator(factory, bytes(3))) {
                    assertKeys(iterator, bytes(2), bytes(2, 0));
                    assertKeys(later, bytes(3), bytes(3, 0));
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void testFactoryReusesBoundUpToTheBufferCapacity(int bytesBeyondCapacity)
            throws RocksDBException {
        final byte[] prefix =
                new byte
                        [ForStPrefixBoundedIteratorFactory.MAX_REUSED_BOUND_LENGTH
                                + bytesBeyondCapacity];
        Arrays.fill(prefix, (byte) 1);
        final byte[] firstKey = Arrays.copyOf(prefix, prefix.length + 1);
        final byte[] secondKey = Arrays.copyOf(prefix, prefix.length + 1);
        secondKey[prefix.length] = 1;
        final byte[] nextPrefixKey = prefix.clone();
        nextPrefixKey[prefix.length - 1] = 2;
        putKeys(firstKey, secondKey, nextPrefixKey);

        try (ForStPrefixBoundedIteratorFactory factory =
                        new ForStPrefixBoundedIteratorFactory(defaultReadOptions);
                ForStIteratorWrapper iterator = createIterator(factory, prefix)) {
            assertThat(factory.isReusedBoundInUse()).isEqualTo(bytesBeyondCapacity == 0);
            assertKeys(iterator, prefix, firstKey, secondKey);
        }
    }

    @Test
    void testFactoryDoesNotInheritOrModifySharedOptions() throws RocksDBException {
        final RocksDB db = forStExtension.getDB();
        try (ColumnFamilyOptions options =
                        new ColumnFamilyOptions().useFixedLengthPrefixExtractor(2);
                ColumnFamilyHandle columnFamily =
                        db.createColumnFamily(new ColumnFamilyDescriptor(bytes(42), options));
                Slice lowerBound = new Slice(bytes(1, 1));
                ReadOptions sharedOptions =
                        new ReadOptions()
                                .setPrefixSameAsStart(true)
                                .setIterateLowerBound(lowerBound)) {
            db.put(columnFamily, bytes(1, 0), bytes());
            db.put(columnFamily, bytes(1, 1), bytes());
            db.put(columnFamily, bytes(2, 0), bytes());

            try (ForStPrefixBoundedIteratorFactory factory =
                            new ForStPrefixBoundedIteratorFactory(sharedOptions);
                    ForStIteratorWrapper iterator =
                            factory.newIterator(db, columnFamily, bytes(1))) {
                // The inherited lower bound would hide [1, 0], and prefixSameAsStart would stop
                // before [1, 1], whose extracted prefix differs from the one of the seek key.
                assertKeys(iterator, bytes(1, 0), bytes(1, 0), bytes(1, 1));
            }

            assertThat(sharedOptions.isOwningHandle()).isTrue();
            assertThat(sharedOptions.prefixSameAsStart()).isTrue();
            assertThat(sharedOptions.autoPrefixMode()).isFalse();
            assertThat(sharedOptions.iterateLowerBound().data()).isEqualTo(bytes(1, 1));
            assertThat(sharedOptions.iterateUpperBound())
                    .withFailMessage("Expected the shared options to have no upper bound")
                    .isNull();
        }
    }

    @Test
    void testFactoryIteratorsUseOptionsSetBeforeTheFirstScan() throws RocksDBException {
        putAndDeleteKeys(1);
        final ReadOptions sharedOptions = defaultReadOptions;

        try (ForStPrefixBoundedIteratorFactory factory =
                new ForStPrefixBoundedIteratorFactory(sharedOptions)) {
            sharedOptions.setMaxSkippableInternalKeys(1);
            try (ForStIteratorWrapper reusedBound = createIterator(factory, bytes(1));
                    ForStIteratorWrapper ownBound = createIterator(factory, bytes(1))) {
                assertThat(factory.isReusedBoundInUse()).isTrue();
                assertTooManyInternalKeysSkipped(reusedBound, bytes(1));
                assertTooManyInternalKeysSkipped(ownBound, bytes(1));
            }
        }
    }

    /**
     * Shows that reused-bound iterators read with the cached options and do not copy the current
     * options per scan. Only a change after the first scan makes this visible, so this test makes
     * one. Production code must not, see the constructor of the factory.
     */
    @Test
    void testReusedBoundIteratorsDoNotCopyOptionsPerScan() throws RocksDBException {
        putAndDeleteKeys(1);
        final ReadOptions sharedOptions = defaultReadOptions;

        try (ForStPrefixBoundedIteratorFactory factory =
                new ForStPrefixBoundedIteratorFactory(sharedOptions)) {
            assertReusedBoundKeys(factory, bytes(1));
            sharedOptions.setMaxSkippableInternalKeys(1);
            try (ForStIteratorWrapper reusedBound = createIterator(factory, bytes(1));
                    ForStIteratorWrapper ownBound = createIterator(factory, bytes(1))) {
                assertThat(factory.isReusedBoundInUse()).isTrue();
                assertKeys(reusedBound, bytes(1));
                assertTooManyInternalKeysSkipped(ownBound, bytes(1));
            }
        }
    }

    /** Each key leaves a value and a tombstone, so a scan of the prefix skips 8 internal keys. */
    private void putAndDeleteKeys(int prefix) throws RocksDBException {
        final RocksDB db = forStExtension.getDB();
        final ColumnFamilyHandle columnFamily = forStExtension.getDefaultColumnFamily();
        for (int i = 0; i < 4; i++) {
            db.put(columnFamily, bytes(prefix, i), bytes());
            db.delete(columnFamily, bytes(prefix, i));
        }
    }

    private static void assertTooManyInternalKeysSkipped(
            ForStIteratorWrapper iterator, byte[] seekKey) {
        iterator.seek(seekKey);
        assertThatThrownBy(iterator::status)
                .isInstanceOf(FlinkRuntimeException.class)
                .hasRootCauseInstanceOf(RocksDBException.class)
                .hasRootCauseMessage("Too many internal keys skipped.");
    }

    @Test
    void testClosedFactoryRejectsNewIterators() {
        final ForStPrefixBoundedIteratorFactory factory =
                new ForStPrefixBoundedIteratorFactory(defaultReadOptions);
        factory.close();

        for (byte[] prefix : new byte[][] {bytes(1), bytes(), bytes(255, 255)}) {
            assertThatThrownBy(() -> createIterator(factory, prefix).close())
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void testFactoryKeepsTheBoundUntilItsIteratorIsClosed() throws RocksDBException {
        putKeys(bytes(1, 0), bytes(2, 0));
        final ForStPrefixBoundedIteratorFactory factory =
                new ForStPrefixBoundedIteratorFactory(defaultReadOptions);
        final ReadOptions reusedOptions;
        try (ForStIteratorWrapper iterator = createIterator(factory, bytes(1))) {
            factory.close();

            // The open iterator still reads the bound through its pointer.
            assertThat(factory.getReusedBoundSlice()).isNotNull();
            reusedOptions = factory.getReusedReadOptions();
            assertThat(reusedOptions).isNotNull();
            assertThat(reusedOptions.isOwningHandle()).isTrue();
            assertKeys(iterator, bytes(1), bytes(1, 0));
            assertThatThrownBy(() -> createIterator(factory, bytes(2)).close())
                    .isInstanceOf(IllegalStateException.class);
        }

        assertThat(factory.isReusedBoundInUse()).isFalse();
        assertThat(factory.getReusedBoundSlice())
                .withFailMessage("Expected the closed factory to have released its slice")
                .isNull();
        assertThat(factory.getReusedReadOptions())
                .withFailMessage("Expected the closed factory to have released its read options")
                .isNull();
        assertThat(reusedOptions.isOwningHandle()).isFalse();
    }

    @Test
    void testFactoryAllocatesBoundsWhenDirectMemoryIsExhausted() throws RocksDBException {
        putKeys(bytes(1, 0), bytes(2, 0), bytes(3, 0));
        final AtomicInteger allocationAttempts = new AtomicInteger();
        try (ForStPrefixBoundedIteratorFactory factory =
                new ForStPrefixBoundedIteratorFactory(
                        defaultReadOptions,
                        capacity -> {
                            allocationAttempts.incrementAndGet();
                            throw new OutOfMemoryError("Direct buffer memory");
                        })) {
            for (int prefix = 1; prefix <= 2; prefix++) {
                try (ForStIteratorWrapper iterator = createIterator(factory, bytes(prefix))) {
                    assertThat(factory.isReusedBoundInUse()).isFalse();
                    assertKeys(iterator, bytes(prefix), bytes(prefix, 0));
                }
            }
        }

        assertThat(allocationAttempts).hasValue(1);
    }

    @Test
    void testWrapperClosesOwnedResources() {
        final ReadOptions sharedOptions = defaultReadOptions;
        try (TrackingSlice upperBound = new TrackingSlice(bytes(2));
                ReadOptions ownedOptions =
                        new ReadOptions(sharedOptions).setIterateUpperBound(upperBound);
                RocksIterator nativeIterator =
                        forStExtension
                                .getDB()
                                .newIterator(
                                        forStExtension.getDefaultColumnFamily(), ownedOptions);
                ForStIteratorWrapper iterator =
                        new ForStIteratorWrapper(nativeIterator, ownedOptions, upperBound)) {
            iterator.close();
            iterator.close();

            assertThat(nativeIterator.isOwningHandle()).isFalse();
            assertThat(ownedOptions.isOwningHandle()).isFalse();
            assertThat(upperBound.isClosed()).isTrue();
            assertThat(sharedOptions.isOwningHandle()).isTrue();
            assertThat(sharedOptions.iterateUpperBound()).isNull();
        }
    }

    @Test
    void testConfiguredSnapshotIsPreserved() throws RocksDBException {
        final RocksDB db = forStExtension.getDB();
        db.put(forStExtension.getDefaultColumnFamily(), bytes(1, 0), bytes(10));
        final Snapshot snapshot = db.getSnapshot();

        try (ReadOptions readOptions = new ReadOptions().setSnapshot(snapshot)) {
            db.put(forStExtension.getDefaultColumnFamily(), bytes(1, 0), bytes(20));
            db.put(forStExtension.getDefaultColumnFamily(), bytes(1, 1), bytes(30));

            try (ForStIteratorWrapper iterator = createIterator(readOptions, bytes(1))) {
                iterator.seek(bytes(1));
                assertThat(iterator.isValid()).isTrue();
                assertThat(iterator.key()).isEqualTo(bytes(1, 0));
                assertThat(iterator.value()).isEqualTo(bytes(10));
                iterator.next();
                assertThat(iterator.isValid()).isFalse();
            }

            assertThat(readOptions.isOwningHandle()).isTrue();
        } finally {
            db.releaseSnapshot(snapshot);
        }
    }

    @Test
    void testUpperBoundWithPrefixExtractor() throws RocksDBException {
        final RocksDB db = forStExtension.getDB();
        try (BloomFilter filter = new BloomFilter(10);
                ColumnFamilyOptions options =
                        new ColumnFamilyOptions()
                                .useFixedLengthPrefixExtractor(1)
                                .setTableFormatConfig(prefixBloomTableConfig(filter));
                ColumnFamilyHandle columnFamily =
                        db.createColumnFamily(new ColumnFamilyDescriptor(bytes(42), options));
                FlushOptions flushOptions = new FlushOptions().setWaitForFlush(true)) {
            db.put(columnFamily, bytes(0, 0), bytes());
            db.put(columnFamily, bytes(1, 0), bytes());
            db.put(columnFamily, bytes(1, 255), bytes());
            db.put(columnFamily, bytes(2, 0), bytes());
            db.flush(flushOptions, columnFamily);

            try (ForStIteratorWrapper iterator =
                    ForStOperationUtils.getForStIteratorBoundedByPrefix(
                            db, columnFamily, defaultReadOptions, bytes(1))) {
                assertKeys(iterator, bytes(1), bytes(1, 0), bytes(1, 255));
            }
        }
    }

    @Test
    void testUpperBoundShorterThanPrefixExtractorDomain() throws RocksDBException {
        final RocksDB db = forStExtension.getDB();
        try (BloomFilter filter = new BloomFilter(10);
                ColumnFamilyOptions options =
                        new ColumnFamilyOptions()
                                .useFixedLengthPrefixExtractor(2)
                                .setTableFormatConfig(prefixBloomTableConfig(filter));
                ColumnFamilyHandle columnFamily =
                        db.createColumnFamily(new ColumnFamilyDescriptor(bytes(42), options));
                FlushOptions flushOptions = new FlushOptions().setWaitForFlush(true)) {
            db.put(columnFamily, bytes(0), bytes());
            db.put(columnFamily, bytes(0, 254, 0), bytes());
            db.put(columnFamily, bytes(0, 255, 0), bytes());
            db.put(columnFamily, bytes(0, 255, 255), bytes());
            db.put(columnFamily, bytes(1), bytes());
            db.put(columnFamily, bytes(1, 0, 0), bytes());
            db.flush(flushOptions, columnFamily);

            try (ForStIteratorWrapper iterator =
                    ForStOperationUtils.getForStIteratorBoundedByPrefix(
                            db, columnFamily, defaultReadOptions, bytes(0, 255))) {
                assertKeys(iterator, bytes(0, 255), bytes(0, 255, 0), bytes(0, 255, 255));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testResumedSeekDoesNotStopAtExtractedPrefix(boolean totalOrderSeek)
            throws RocksDBException {
        final RocksDB db = forStExtension.getDB();
        try (ColumnFamilyOptions options =
                        new ColumnFamilyOptions().useFixedLengthPrefixExtractor(2);
                ColumnFamilyHandle columnFamily =
                        db.createColumnFamily(new ColumnFamilyDescriptor(bytes(42), options));
                ReadOptions readOptions =
                        new ReadOptions()
                                .setPrefixSameAsStart(true)
                                .setTotalOrderSeek(totalOrderSeek)) {
            db.put(columnFamily, bytes(1, 0), bytes());
            db.put(columnFamily, bytes(1, 1), bytes());
            db.put(columnFamily, bytes(2, 0), bytes());

            try (ForStIteratorWrapper iterator =
                    ForStOperationUtils.getForStIteratorBoundedByPrefix(
                            db, columnFamily, readOptions, bytes(1))) {
                // The map prefix is [1], but the resume key's extracted prefix is [1, 0].
                assertKeys(iterator, bytes(1, 0), bytes(1, 0), bytes(1, 1));
            }

            assertThat(readOptions.prefixSameAsStart()).isTrue();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testInitialSeekDoesNotStopAtExtractedPrefix(boolean totalOrderSeek)
            throws RocksDBException {
        final RocksDB db = forStExtension.getDB();
        // ForSt enforces prefixSameAsStart regardless of totalOrderSeek, so both are covered.
        try (ColumnFamilyOptions options = new ColumnFamilyOptions().useCappedPrefixExtractor(2);
                ColumnFamilyHandle columnFamily =
                        db.createColumnFamily(new ColumnFamilyDescriptor(bytes(42), options));
                ReadOptions readOptions =
                        new ReadOptions()
                                .setPrefixSameAsStart(true)
                                .setTotalOrderSeek(totalOrderSeek)) {
            db.put(columnFamily, bytes(1, 0), bytes());
            db.put(columnFamily, bytes(1, 1), bytes());
            db.put(columnFamily, bytes(2, 0), bytes());

            try (ForStIteratorWrapper iterator =
                    ForStOperationUtils.getForStIteratorBoundedByPrefix(
                            db, columnFamily, readOptions, bytes(1))) {
                // The bare prefix [1] is its own extracted prefix, which no stored key shares.
                assertKeys(iterator, bytes(1), bytes(1, 0), bytes(1, 1));
            }

            assertThat(readOptions.prefixSameAsStart()).isTrue();
        }
    }

    @Test
    void testConfiguredLowerBoundDoesNotClampSeek() throws RocksDBException {
        final RocksDB db = forStExtension.getDB();
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
                ColumnFamilyHandle columnFamily =
                        db.createColumnFamily(new ColumnFamilyDescriptor(bytes(42), options));
                Slice lowerBound = new Slice(bytes(1, 1));
                ReadOptions readOptions = new ReadOptions().setIterateLowerBound(lowerBound)) {
            db.put(columnFamily, bytes(1, 0), bytes());
            db.put(columnFamily, bytes(1, 1), bytes());
            db.put(columnFamily, bytes(2, 0), bytes());

            try (ForStIteratorWrapper iterator =
                    ForStOperationUtils.getForStIteratorBoundedByPrefix(
                            db, columnFamily, readOptions, bytes(1))) {
                // An inherited lower bound would clamp the seek to [1, 1].
                assertKeys(iterator, bytes(1, 0), bytes(1, 0), bytes(1, 1));
            }

            assertThat(readOptions.iterateLowerBound().data()).isEqualTo(bytes(1, 1));
        }
    }

    @ParameterizedTest
    @MethodSource("prefixBloomRanges")
    void testPrefixBloomFiltersRespectBoundsAndConfiguredTotalOrderSeek(
            byte[] prefix, int extractorLength, boolean filterCompatible, boolean totalOrderSeek)
            throws RocksDBException {
        final RocksDB db = forStExtension.getDB();
        try (BloomFilter filter = new BloomFilter(10);
                ColumnFamilyOptions options =
                        new ColumnFamilyOptions()
                                .useFixedLengthPrefixExtractor(extractorLength)
                                .setTableFormatConfig(prefixBloomTableConfig(filter));
                ColumnFamilyHandle columnFamily =
                        db.createColumnFamily(new ColumnFamilyDescriptor(bytes(42), options));
                FlushOptions flushOptions = new FlushOptions().setWaitForFlush(true);
                ReadOptions readOptions = new ReadOptions().setTotalOrderSeek(totalOrderSeek);
                // Each call owns a separate native shared_ptr wrapper that must be closed.
                Statistics statistics = forStExtension.getDbOptions().statistics()) {
            db.put(columnFamily, bytes(0, 0, 0), bytes());
            db.put(columnFamily, bytes(2, 0, 0), bytes());
            db.flush(flushOptions, columnFamily);

            final long filterLookupsBefore = filterLookups(statistics);
            try (ForStIteratorWrapper iterator =
                    ForStOperationUtils.getForStIteratorBoundedByPrefix(
                            db, columnFamily, readOptions, prefix)) {
                assertKeys(iterator, prefix);
            }

            // Filter block accesses prove that the SST prefix Bloom filter was consulted.
            assertThat(filterLookups(statistics) - filterLookupsBefore)
                    .isEqualTo(filterCompatible && !totalOrderSeek ? 1 : 0);
            assertThat(readOptions.totalOrderSeek()).isEqualTo(totalOrderSeek);
            assertThat(readOptions.autoPrefixMode()).isFalse();
            assertThat(readOptions.iterateUpperBound()).isNull();
        }
    }

    private static Stream<Arguments> prefixBloomRanges() {
        return Stream.of(
                // The bound shares the seek key's extracted prefix.
                Arguments.of(bytes(1, 0), 1, true, false),
                Arguments.of(bytes(1, 0), 1, true, true),
                // The bound is the immediate successor of the extracted prefix.
                Arguments.of(bytes(1), 1, true, false),
                Arguments.of(bytes(1), 1, true, true),
                // The bound is shorter than the extractor, so no Bloom filter can be consulted.
                Arguments.of(bytes(0, 255), 2, false, false));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPrefixRangeSpansMultipleExtractedPrefixes(boolean capped) throws RocksDBException {
        final RocksDB db = forStExtension.getDB();
        try (BloomFilter filter = new BloomFilter(10);
                ColumnFamilyOptions options =
                        new ColumnFamilyOptions()
                                .setTableFormatConfig(prefixBloomTableConfig(filter))) {
            if (capped) {
                options.useCappedPrefixExtractor(2);
            } else {
                options.useFixedLengthPrefixExtractor(2);
            }
            try (ColumnFamilyHandle columnFamily =
                            db.createColumnFamily(new ColumnFamilyDescriptor(bytes(42), options));
                    FlushOptions flushOptions = new FlushOptions().setWaitForFlush(true)) {
                final byte[][] expectedKeys =
                        new byte[][] {bytes(1), bytes(1, 0), bytes(1, 1, 0), bytes(1, 255)};
                db.put(columnFamily, bytes(0), bytes());
                for (byte[] key : expectedKeys) {
                    db.put(columnFamily, key, bytes());
                }
                db.put(columnFamily, bytes(2), bytes());
                db.flush(flushOptions, columnFamily);

                try (ForStIteratorWrapper iterator =
                        ForStOperationUtils.getForStIteratorBoundedByPrefix(
                                db, columnFamily, defaultReadOptions, bytes(1))) {
                    assertKeys(iterator, bytes(1), expectedKeys);
                }
            }
        }
    }

    private static BlockBasedTableConfig prefixBloomTableConfig(BloomFilter filter) {
        return new BlockBasedTableConfig()
                .setFilterPolicy(filter)
                .setWholeKeyFiltering(false)
                .setCacheIndexAndFilterBlocks(true);
    }

    private static long filterLookups(Statistics statistics) {
        return statistics.getTickerCount(TickerType.BLOCK_CACHE_FILTER_HIT)
                + statistics.getTickerCount(TickerType.BLOCK_CACHE_FILTER_MISS);
    }

    private ForStIteratorWrapper createIterator(ReadOptions readOptions, byte[] prefix) {
        return ForStOperationUtils.getForStIteratorBoundedByPrefix(
                forStExtension.getDB(),
                forStExtension.getDefaultColumnFamily(),
                readOptions,
                prefix);
    }

    private ForStIteratorWrapper createIterator(
            ForStPrefixBoundedIteratorFactory factory, byte[] prefix) {
        return factory.newIterator(
                forStExtension.getDB(), forStExtension.getDefaultColumnFamily(), prefix);
    }

    private void putKeys(byte[]... keys) throws RocksDBException {
        for (byte[] key : keys) {
            forStExtension.getDB().put(forStExtension.getDefaultColumnFamily(), key, bytes());
        }
    }

    private static void assertKeys(
            ForStIteratorWrapper iterator, byte[] seekKey, byte[]... expectedKeys) {
        iterator.seek(seekKey);
        for (byte[] expectedKey : expectedKeys) {
            assertThat(iterator.isValid()).isTrue();
            assertThat(iterator.key()).isEqualTo(expectedKey);
            iterator.next();
        }
        assertThat(iterator.isValid()).isFalse();
    }

    private static byte[] bytes(int... values) {
        final byte[] bytes = new byte[values.length];
        for (int i = 0; i < values.length; i++) {
            bytes[i] = (byte) values[i];
        }
        return bytes;
    }

    private static final class TrackingSlice extends Slice {

        private TrackingSlice(byte[] data) {
            super(data);
        }

        private boolean isClosed() {
            return !isOwningHandle();
        }
    }
}
