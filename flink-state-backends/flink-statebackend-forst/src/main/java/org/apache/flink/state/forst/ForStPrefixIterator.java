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

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.util.IOUtils;

import org.forstdb.ColumnFamilyHandle;
import org.forstdb.ReadOptions;
import org.forstdb.RocksDB;
import org.forstdb.RocksIterator;
import org.forstdb.Slice;

import javax.annotation.Nullable;

import java.io.Closeable;

/**
 * The iterator of the asynchronous requests that scan the keys starting with a prefix, such as the
 * entries of one map.
 *
 * <p>The iterator stops at the end of the prefix. Without that bound, a scan that has passed the
 * last live key of the prefix keeps reading into the following keys, possibly through many
 * tombstones, before it reports the end. See {@link ForStOperationUtils#getPrefixEnd} for the
 * bound.
 *
 * <p>ForSt reads the bound through a pointer for the lifetime of the iterator, so the native slice
 * that holds the bound and the read options that point to it have to outlive the iterator. An
 * iterator from {@link #create} owns both and closes them after the iterator. An iterator request
 * uses it, because it can hand its iterator to a later request and many such iterators can be open
 * at a time. An iterator from a {@link ForStPrefixBoundPool} borrows both and returns them when it
 * is closed.
 *
 * <p>The methods forward to the native iterator without checking its status. {@link
 * org.apache.flink.state.forst.sync.ForStIteratorWrapper} is the iterator that checks it.
 */
final class ForStPrefixIterator implements Closeable {

    private final RocksIterator iterator;

    /** The read options of a bound that this iterator owns. */
    @Nullable private final ReadOptions ownedReadOptions;

    /** The upper bound that this iterator owns. */
    @Nullable private final Slice ownedUpperBound;

    /** The pool that {@link #pooledBound} returns to. */
    @Nullable private final ForStPrefixBoundPool pool;

    /** The bound that this iterator borrows from {@link #pool}. */
    @Nullable private final ForStPrefixBoundPool.PooledBound pooledBound;

    private boolean closed;

    /** Creates an iterator that owns its bound, or has none if both arguments are null. */
    @VisibleForTesting
    ForStPrefixIterator(
            RocksIterator iterator,
            @Nullable ReadOptions ownedReadOptions,
            @Nullable Slice ownedUpperBound) {
        this.iterator = iterator;
        this.ownedReadOptions = ownedReadOptions;
        this.ownedUpperBound = ownedUpperBound;
        this.pool = null;
        this.pooledBound = null;
    }

    /** Creates an iterator that returns {@code pooledBound} to {@code pool} when it is closed. */
    ForStPrefixIterator(
            RocksIterator iterator,
            ForStPrefixBoundPool pool,
            ForStPrefixBoundPool.PooledBound pooledBound) {
        this.iterator = iterator;
        this.ownedReadOptions = null;
        this.ownedUpperBound = null;
        this.pool = pool;
        this.pooledBound = pooledBound;
    }

    /**
     * Creates an iterator over the keys of {@code columnFamilyHandle} that start with {@code
     * prefix}, with a bound of its own. The caller positions it with {@link #seek}. A prefix
     * without an upper bound gets an unbounded iterator: no key outside such a prefix can follow
     * it.
     */
    static ForStPrefixIterator create(
            RocksDB db, ColumnFamilyHandle columnFamilyHandle, byte[] prefix) {
        final byte[] prefixEnd = ForStOperationUtils.getPrefixEnd(prefix);
        if (prefixEnd == null) {
            return new ForStPrefixIterator(
                    db.newIterator(columnFamilyHandle), (ReadOptions) null, null);
        }

        final Slice upperBound = new Slice(prefixEnd);
        ReadOptions readOptions = null;
        try {
            readOptions = ForStOperationUtils.createForPrefixBoundedIterators(upperBound);
            return new ForStPrefixIterator(
                    db.newIterator(columnFamilyHandle, readOptions), readOptions, upperBound);
        } catch (RuntimeException | Error e) {
            IOUtils.closeQuietly(readOptions);
            IOUtils.closeQuietly(upperBound);
            throw e;
        }
    }

    void seek(byte[] target) {
        iterator.seek(target);
    }

    boolean isValid() {
        return iterator.isValid();
    }

    byte[] key() {
        return iterator.key();
    }

    byte[] value() {
        return iterator.value();
    }

    void next() {
        iterator.next();
    }

    @VisibleForTesting
    @Nullable
    ForStPrefixBoundPool.PooledBound getPooledBound() {
        return pooledBound;
    }

    @Override
    public void close() {
        if (closed) {
            // A second return of the pooled bound would let two iterators share it.
            return;
        }
        closed = true;
        // The iterator is closed first, because it points to the upper bound.
        try (ownedUpperBound;
                ownedReadOptions) {
            iterator.close();
        } finally {
            if (pooledBound != null) {
                pool.release(pooledBound);
            }
        }
    }
}
