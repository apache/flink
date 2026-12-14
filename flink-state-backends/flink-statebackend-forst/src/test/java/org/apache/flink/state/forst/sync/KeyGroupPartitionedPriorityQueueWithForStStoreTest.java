/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.state.forst.sync;

import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.runtime.state.CompositeKeySerializationUtils;
import org.apache.flink.runtime.state.InternalPriorityQueue;
import org.apache.flink.runtime.state.InternalPriorityQueueTestBase;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.heap.KeyGroupPartitionedPriorityQueue;
import org.apache.flink.state.forst.ForStDBWriteBatchWrapper;
import org.apache.flink.state.forst.ForStExtension;
import org.apache.flink.util.IOUtils;

import org.forstdb.FlushOptions;
import org.forstdb.MutableColumnFamilyOptions;
import org.forstdb.ReadOptions;
import org.forstdb.RocksDB;
import org.forstdb.TableProperties;
import org.forstdb.WriteOptions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Test of {@link KeyGroupPartitionedPriorityQueue} powered by a {@link
 * ForStDBCachingPriorityQueueSet}.
 */
class KeyGroupPartitionedPriorityQueueWithForStStoreTest extends InternalPriorityQueueTestBase {

    @RegisterExtension public final ForStExtension forStExtension = new ForStExtension();

    private WriteOptions writeOptions;

    private ReadOptions readOptions;

    private ForStDBWriteBatchWrapper batchWrapper;

    @BeforeEach
    void setUp() {
        writeOptions = new WriteOptions().setDisableWAL(true);
        readOptions = new ReadOptions();
        batchWrapper = new ForStDBWriteBatchWrapper(forStExtension.getDB(), writeOptions);
    }

    @AfterEach
    void tearDown() {
        IOUtils.closeQuietly(batchWrapper);
        IOUtils.closeQuietly(readOptions);
        IOUtils.closeQuietly(writeOptions);
    }

    @Test
    void testQueueInitializationDoesNotScanTombstonesOutsideKeyGroupRange() throws Exception {
        // Deleted entries of the key group right after the range, as left behind by rescaling.
        createTombstonesInKeyGroup(128, 512);
        readOptions.setMaxSkippableInternalKeys(8);
        final InternalPriorityQueue<TestElement> queue =
                new KeyGroupPartitionedPriorityQueue<>(
                        KEY_EXTRACTOR_FUNCTION,
                        TEST_ELEMENT_PRIORITY_COMPARATOR,
                        newFactory(),
                        new KeyGroupRange(0, 127),
                        512);

        assertThat(queue.isEmpty()).isTrue();
    }

    @Test
    void testCacheRefillKeepsBoundsOfKeyGroup() throws Exception {
        final ForStDBCachingPriorityQueueSet<TestElement> queue =
                newPriorityQueueForKeyGroup(255, 512, 1);
        final TestElement first = new TestElement(1, 1);
        final TestElement second = new TestElement(2, 2);
        queue.add(first);
        queue.add(second);
        assertThat(queue.poll()).isEqualTo(first);
        createTombstonesInKeyGroup(256, 512);

        readOptions.setMaxSkippableInternalKeys(8);
        assertThat(queue.poll()).isEqualTo(second);
        assertThat(queue.poll()).isNull();
    }

    private void createTombstonesInKeyGroup(int keyGroupId, int numKeyGroups) throws Exception {
        final RocksDB db = forStExtension.getDB();
        db.setOptions(
                forStExtension.getDefaultColumnFamily(),
                MutableColumnFamilyOptions.builder().setDisableAutoCompactions(true).build());

        final byte[][] keys = new byte[32][];
        final DataOutputSerializer output = new DataOutputSerializer(32);
        for (int i = 0; i < keys.length; i++) {
            output.clear();
            CompositeKeySerializationUtils.writeKeyGroup(
                    keyGroupId,
                    CompositeKeySerializationUtils.computeRequiredBytesInKeyGroupPrefix(
                            numKeyGroups),
                    output);
            TestElementSerializer.INSTANCE.serialize(new TestElement(i, i), output);
            keys[i] = output.getCopyOfBuffer();
            db.put(forStExtension.getDefaultColumnFamily(), keys[i], new byte[0]);
        }

        try (FlushOptions flushOptions = new FlushOptions().setWaitForFlush(true)) {
            batchWrapper.flush();
            db.flush(flushOptions);
            for (byte[] key : keys) {
                db.delete(forStExtension.getDefaultColumnFamily(), key);
            }
            db.flush(flushOptions);
        }

        assertThat(
                        db.getPropertiesOfAllTables().values().stream()
                                .mapToLong(TableProperties::getNumDeletions)
                                .sum())
                .isGreaterThanOrEqualTo(keys.length);
    }

    @Override
    protected InternalPriorityQueue<TestElement> newPriorityQueue(int initialCapacity) {
        return new KeyGroupPartitionedPriorityQueue<>(
                KEY_EXTRACTOR_FUNCTION,
                TEST_ELEMENT_PRIORITY_COMPARATOR,
                newFactory(),
                KEY_GROUP_RANGE,
                KEY_GROUP_RANGE.getNumberOfKeyGroups());
    }

    @Override
    protected boolean testSetSemanticsAgainstDuplicateElements() {
        return true;
    }

    private KeyGroupPartitionedPriorityQueue.PartitionQueueSetFactory<
                    TestElement, ForStDBCachingPriorityQueueSet<TestElement>>
            newFactory() {

        return (keyGroupId, numKeyGroups, keyExtractorFunction, elementComparator) ->
                newPriorityQueueForKeyGroup(keyGroupId, numKeyGroups, 32);
    }

    private ForStDBCachingPriorityQueueSet<TestElement> newPriorityQueueForKeyGroup(
            int keyGroupId, int numKeyGroups, int cacheSize) {
        final int keyGroupPrefixBytes =
                CompositeKeySerializationUtils.computeRequiredBytesInKeyGroupPrefix(numKeyGroups);
        return new ForStDBCachingPriorityQueueSet<>(
                keyGroupId,
                keyGroupPrefixBytes,
                forStExtension.getDB(),
                readOptions,
                forStExtension.getDefaultColumnFamily(),
                TestElementSerializer.INSTANCE,
                new DataOutputSerializer(128),
                new DataInputDeserializer(),
                batchWrapper,
                new TreeOrderedSetCache(cacheSize));
    }
}
