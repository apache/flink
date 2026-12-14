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

import org.apache.flink.api.common.typeutils.base.IntSerializer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.runtime.operators.testutils.MockEnvironment;

import org.forstdb.ColumnFamilyHandle;
import org.forstdb.ReadOptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.flink.state.forst.ForStPrefixBoundPool.MAX_POOLED_BOUND_LENGTH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests the reuse and the ownership of the upper bounds of a {@link ForStPrefixBoundPool}. */
class ForStPrefixBoundPoolTest extends ForStDBOperationTestBase {

    private ColumnFamilyHandle columnFamily;

    @BeforeEach
    void createColumnFamily() throws Exception {
        columnFamily = createColumnFamilyHandle("pool");
    }

    @Test
    void testBoundIsReusedAfterItsIteratorIsClosed() throws Exception {
        putKeys(bytes(1, 0), bytes(2, 0), bytes(3, 0));

        final ForStPrefixBoundPool.PooledBound firstBound;
        try (ForStPrefixIterator iterator = newIterator(bytes(1))) {
            firstBound = iterator.getPooledBound();
            assertThat(firstBound).isNotNull();
            assertThat(prefixBoundPool.getNumberOfIdleBounds()).isZero();
            assertKeys(iterator, bytes(1), bytes(1, 0));
        }
        assertThat(prefixBoundPool.getNumberOfIdleBounds()).isOne();

        // The second scan has a longer bound, which the pooled bound adopts.
        try (ForStPrefixIterator iterator = newIterator(bytes(2, 0))) {
            assertThat(iterator.getPooledBound()).isSameAs(firstBound);
            assertKeys(iterator, bytes(2, 0), bytes(2, 0));
        }
        // The third scan has a shorter bound again. Keeping the length of the second bound would
        // make it [2, 1], which lets the scan reach [2, 0].
        try (ForStPrefixIterator iterator = newIterator(bytes(1))) {
            assertThat(iterator.getPooledBound()).isSameAs(firstBound);
            assertKeys(iterator, bytes(1), bytes(1, 0));
        }
        assertThat(prefixBoundPool.getNumberOfIdleBounds()).isOne();
    }

    @Test
    void testOpenIteratorsKeepTheirOwnBounds() throws Exception {
        putKeys(bytes(1, 0), bytes(2, 0), bytes(3, 0));

        try (ForStPrefixIterator first = newIterator(bytes(1));
                ForStPrefixIterator second = newIterator(bytes(2))) {
            assertThat(second.getPooledBound()).isNotSameAs(first.getPooledBound());
            // The second iterator wrote its bound after the first one was created.
            assertKeys(first, bytes(1), bytes(1, 0));
            assertKeys(second, bytes(2), bytes(2, 0));
        }

        assertThat(prefixBoundPool.getNumberOfIdleBounds()).isEqualTo(2);
    }

    @Test
    void testClosingAnIteratorTwiceReturnsItsBoundOnce() throws Exception {
        putKeys(bytes(1, 0), bytes(2, 0));
        final ForStPrefixIterator closedTwice = newIterator(bytes(1));
        closedTwice.close();

        try (ForStPrefixIterator iterator = newIterator(bytes(2))) {
            closedTwice.close();

            assertThat(prefixBoundPool.getNumberOfIdleBounds()).isZero();
            assertKeys(iterator, bytes(2), bytes(2, 0));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void testBoundIsPooledUpToTheBufferCapacity(int bytesBeyondCapacity) throws Exception {
        final byte[] prefix = new byte[MAX_POOLED_BOUND_LENGTH + bytesBeyondCapacity];
        Arrays.fill(prefix, (byte) 1);
        final byte[] key = Arrays.copyOf(prefix, prefix.length + 1);
        final byte[] nextKey = prefix.clone();
        nextKey[nextKey.length - 1] = 2;
        putKeys(key, nextKey);

        try (ForStPrefixIterator iterator = newIterator(prefix)) {
            assertThat(iterator.getPooledBound() != null)
                    .as("Whether the bound of %d bytes is pooled", prefix.length)
                    .isEqualTo(bytesBeyondCapacity == 0);
            assertKeys(iterator, prefix, key);
        }
    }

    @Test
    void testPrefixWithoutUpperBound() throws Exception {
        final byte[] prefix = bytes(0xFF, 0xFF);
        putKeys(bytes(0xFF, 0xFF, 7));

        try (ForStPrefixIterator iterator = newIterator(prefix)) {
            assertThat(iterator.getPooledBound()).isNull();
            assertKeys(iterator, prefix, bytes(0xFF, 0xFF, 7));
        }
    }

    @Test
    void testScansGetTheirOwnBoundWhenDirectMemoryIsExhausted() throws Exception {
        putKeys(bytes(1, 0), bytes(2, 0), bytes(3, 0));
        final AtomicInteger allocationAttempts = new AtomicInteger();
        try (ForStPrefixBoundPool pool =
                new ForStPrefixBoundPool(
                        capacity -> {
                            allocationAttempts.incrementAndGet();
                            throw new OutOfMemoryError("Direct buffer memory");
                        })) {
            for (int prefix = 1; prefix <= 2; prefix++) {
                try (ForStPrefixIterator iterator =
                        pool.newIterator(db, columnFamily, bytes(prefix))) {
                    assertThat(iterator.getPooledBound()).isNull();
                    assertKeys(iterator, bytes(prefix), bytes(prefix, 0));
                }
            }
        }

        assertThat(allocationAttempts).hasValue(1);
    }

    @Test
    void testHeapOutOfMemoryErrorIsRethrown() {
        final OutOfMemoryError heapError = new OutOfMemoryError("Java heap space");
        try (ForStPrefixBoundPool pool =
                new ForStPrefixBoundPool(
                        capacity -> {
                            throw heapError;
                        })) {
            assertThatThrownBy(() -> pool.newIterator(db, columnFamily, bytes(1)).close())
                    .isSameAs(heapError);
        }
    }

    @Test
    void testClosedPoolClosesIdleBoundsAndBoundsOfOpenIterators() throws Exception {
        putKeys(bytes(1, 0), bytes(2, 0), bytes(3, 0));
        // Closed in the test. The resource block closes it if an assertion fails before.
        try (ForStPrefixIterator openIterator = newIterator(bytes(2))) {
            final ReadOptions boundInUse = openIterator.getPooledBound().getReadOptions();
            // A second scan while the first iterator is open leaves a second bound in the pool.
            final ReadOptions idleBound;
            try (ForStPrefixIterator iterator = newIterator(bytes(1))) {
                idleBound = iterator.getPooledBound().getReadOptions();
            }
            assertThat(idleBound).isNotSameAs(boundInUse);

            prefixBoundPool.close();

            assertThat(idleBound.isOwningHandle()).isFalse();
            // The open iterator still reads up to its bound.
            assertThat(boundInUse.isOwningHandle()).isTrue();
            assertKeys(openIterator, bytes(2), bytes(2, 0));
            openIterator.close();
            assertThat(boundInUse.isOwningHandle()).isFalse();
            assertThat(prefixBoundPool.getNumberOfIdleBounds()).isZero();
        }

        // A scan that starts after the pool was closed gets a bound of its own.
        try (ForStPrefixIterator iterator = newIterator(bytes(3))) {
            assertThat(iterator.getPooledBound()).isNull();
            assertKeys(iterator, bytes(3), bytes(3, 0));
        }
    }

    /** Whichever of the two sees the other one first has to close the returned bound. */
    @Test
    void testBoundReturnedWhileThePoolIsClosedIsClosed() throws Exception {
        putKeys(bytes(1, 0));
        final ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            for (int i = 0; i < 500; i++) {
                final ForStPrefixBoundPool pool = new ForStPrefixBoundPool();
                final ForStPrefixIterator iterator = pool.newIterator(db, columnFamily, bytes(1));
                final ReadOptions bound = iterator.getPooledBound().getReadOptions();
                final CyclicBarrier start = new CyclicBarrier(2);
                final Future<?> release =
                        executor.submit(
                                () -> {
                                    start.await();
                                    iterator.close();
                                    return null;
                                });

                start.await();
                pool.close();
                release.get();

                assertThat(bound.isOwningHandle()).isFalse();
                assertThat(pool.getNumberOfIdleBounds()).isZero();
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testBackendDisposeClosesThePool(@TempDir File temporaryDirectory) throws Exception {
        FileSystem.initialize(new Configuration(), null);
        final Configuration configuration = new Configuration();
        configuration.set(ForStOptions.PRIMARY_DIRECTORY, temporaryDirectory.toURI().toString());
        final ReadOptions idleBound;
        try (MockEnvironment environment =
                ForStStateTestBase.getMockEnvironment(temporaryDirectory)) {
            final ForStKeyedStateBackend<Integer> backend =
                    ForStTestUtils.createKeyedStateBackend(
                            new ForStStateBackend().configure(configuration, null),
                            environment,
                            IntSerializer.INSTANCE);
            try {
                try (ForStPrefixIterator iterator =
                        backend.getPrefixBoundPool()
                                .newIterator(
                                        backend.db,
                                        backend.db.getDefaultColumnFamily(),
                                        bytes(1))) {
                    idleBound = iterator.getPooledBound().getReadOptions();
                }
                assertThat(idleBound.isOwningHandle()).isTrue();
            } finally {
                backend.dispose();
            }
        }

        assertThat(idleBound.isOwningHandle()).isFalse();
    }

    @Test
    void testConcurrentScansDoNotShareBounds() throws Exception {
        final int threads = 4;
        final int scansPerThread = 2_000;
        for (int prefix = 0; prefix < threads; prefix++) {
            putKeys(bytes(prefix, 0), bytes(prefix, 1));
        }

        final ExecutorService executor = Executors.newFixedThreadPool(threads);
        try {
            final CompletableFuture<?>[] scans = new CompletableFuture<?>[threads];
            for (int thread = 0; thread < threads; thread++) {
                final int prefix = thread;
                scans[thread] =
                        CompletableFuture.runAsync(
                                () -> {
                                    for (int i = 0; i < scansPerThread; i++) {
                                        try (ForStPrefixIterator iterator =
                                                newIterator(bytes(prefix))) {
                                            assertKeys(
                                                    iterator,
                                                    bytes(prefix),
                                                    bytes(prefix, 0),
                                                    bytes(prefix, 1));
                                        }
                                    }
                                },
                                executor);
            }
            // Unlike waiting for each scan in turn, allOf also waits for the other scans when one
            // fails. Otherwise tearDown would close the database while they still use it.
            CompletableFuture.allOf(scans).get();
        } finally {
            executor.shutdownNow();
        }

        assertThat(prefixBoundPool.getNumberOfIdleBounds()).isBetween(1, threads);
    }

    private ForStPrefixIterator newIterator(byte[] prefix) {
        return prefixBoundPool.newIterator(db, columnFamily, prefix);
    }

    private void putKeys(byte[]... keys) throws Exception {
        for (byte[] key : keys) {
            db.put(columnFamily, key, new byte[0]);
        }
    }

    /** Asserts that a scan from {@code prefix} returns exactly {@code expectedKeys}. */
    private static void assertKeys(
            ForStPrefixIterator iterator, byte[] prefix, byte[]... expectedKeys) {
        iterator.seek(prefix);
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
}
