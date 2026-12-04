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

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.IOUtils;
import org.apache.flink.util.Preconditions;

import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.DirectSlice;
import org.rocksdb.ReadOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksIterator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.nio.ByteBuffer;
import java.util.function.IntFunction;

/**
 * Creates prefix-bounded iterators for MapState scans and reuses the native resources of their
 * upper bound from one scan to the next.
 *
 * <p>An iterator bounded by a key prefix needs its upper bound in a native slice and read options
 * that point to that slice. Creating and releasing both for every scan costs JNI calls and native
 * allocations, which is noticeable for short scans such as {@code isEmpty()}. Instead, the factory
 * keeps a direct buffer, a {@link DirectSlice} that points into that buffer, and one bounded copy
 * of the read options whose upper bound is that slice. A scan writes its upper bound into the
 * buffer and creates its iterator with the cached options.
 *
 * <p>RocksDB reads the upper bound through a pointer for the lifetime of the iterator. Therefore at
 * most one open iterator owns the reused bound, and the buffer is only rewritten when no iterator
 * owns it. The cached options are never modified after they are created, and they are only closed
 * when no iterator created from them is open.
 *
 * <p>The cached options are copied from the given read options at the first scan that reuses the
 * bound, so later changes to the given options do not reach them. Scans that cannot reuse the bound
 * get a bound and a copy of the current options of their own: a scan while another iterator owns
 * the reused bound, a scan whose bound is longer than the buffer, and every scan once the buffer
 * could not be allocated for lack of direct memory. A prefix without an upper bound gets an
 * unbounded iterator with the given options as they are.
 *
 * <p>Only the task thread may use this unsynchronized factory. Queryable State server threads scan
 * MapState concurrently with it, so their scans stay out of the factory: the iterator of {@link
 * RocksDBMapState#getSerializedValue} creates a bound and a copy of the read options of its own for
 * every cache refill.
 */
final class PrefixBoundedIteratorFactory implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(PrefixBoundedIteratorFactory.class);

    /** Capacity of {@link #reusedBound}. A longer bound gets a slice of its own. */
    @VisibleForTesting static final int MAX_REUSED_BOUND_LENGTH = 256;

    /** Owned by the caller. Every iterator reads with these options or with a bounded copy. */
    private final ReadOptions readOptions;

    /** Allocates {@link #reusedBound}. */
    private final IntFunction<ByteBuffer> boundAllocator;

    /**
     * Direct buffer that holds the upper bound of the iterator that owns it. Its limit is the
     * length of that bound. Allocated on the first scan that reuses the bound.
     */
    @Nullable private ByteBuffer reusedBound;

    /**
     * Native slice that points into {@link #reusedBound}, so a new bound is written from Java. Only
     * a change of the bound length needs a JNI call.
     */
    @Nullable private DirectSlice reusedBoundSlice;

    /**
     * Bounded copy of {@link #readOptions} with {@link #reusedBoundSlice} as upper bound, used by
     * every iterator that owns the reused bound.
     */
    @Nullable private ReadOptions reusedReadOptions;

    /** The open iterator that uses the reused bound, or {@code null} if the bound is free. */
    @Nullable private ReusedBoundIterator boundOwner;

    /** Prevents retries of the shared direct-buffer allocation after direct memory runs out. */
    private boolean directMemoryUnavailable;

    private boolean closed;

    /**
     * Creates a factory for iterators that read with {@code readOptions}. The bounded copy for the
     * reused bound is made once, at the first scan that reuses the bound, so {@code readOptions}
     * must not change after the first scan: the copy would not see the change. In particular, they
     * must not carry a snapshot, because the copy would keep pointing at it after the snapshot is
     * released.
     */
    PrefixBoundedIteratorFactory(ReadOptions readOptions) {
        this(readOptions, ByteBuffer::allocateDirect);
    }

    @VisibleForTesting
    PrefixBoundedIteratorFactory(ReadOptions readOptions, IntFunction<ByteBuffer> boundAllocator) {
        this.readOptions = readOptions;
        this.boundAllocator = boundAllocator;
    }

    RocksIteratorWrapper newIterator(
            RocksDB db, ColumnFamilyHandle columnFamilyHandle, byte[] prefix) {
        Preconditions.checkState(!closed, "The iterator factory is closed.");
        final int length = RocksDBOperationUtils.getPrefixEndLength(prefix);
        if (!canReuseBound(length) || !allocateReusedBoundIfAbsent(length)) {
            // Own bound and options copy, or unbounded if the prefix has no upper bound.
            return RocksDBOperationUtils.getRocksIteratorBoundedByPrefix(
                    db, columnFamilyHandle, readOptions, prefix);
        }

        if (length != reusedBound.limit()) {
            reusedBoundSlice.setLength(length);
            reusedBound.limit(length);
        }
        reusedBound.rewind();
        reusedBound.put(prefix, 0, length - 1);
        reusedBound.put((byte) (prefix[length - 1] + 1));

        boundOwner = new ReusedBoundIterator(db.newIterator(columnFamilyHandle, reusedReadOptions));
        return boundOwner;
    }

    /**
     * Returns whether the scan has an upper bound that fits the buffer and no iterator owns the
     * reused bound.
     */
    private boolean canReuseBound(int length) {
        return length > 0 && boundOwner == null && length <= MAX_REUSED_BOUND_LENGTH;
    }

    /**
     * Allocates the buffer, the slice that points into it and the bounded read options, unless they
     * exist already. Returns whether they exist afterwards, which is {@code false} only if no
     * direct memory is left for the buffer.
     */
    private boolean allocateReusedBoundIfAbsent(int length) {
        if (reusedBound != null) {
            return true;
        }
        if (directMemoryUnavailable) {
            return false;
        }
        final ByteBuffer buffer;
        try {
            buffer = boundAllocator.apply(MAX_REUSED_BOUND_LENGTH);
        } catch (OutOfMemoryError e) {
            if (!ExceptionUtils.isDirectOutOfMemoryError(e)) {
                throw e;
            }
            // A private RocksDB slice does not use the JVM's direct-buffer allowance.
            directMemoryUnavailable = true;
            LOG.warn(
                    "No direct memory is left for the reused upper bound of MapState scans."
                            + " Every scan of this backend creates its own bound and copy of the"
                            + " read options instead.");
            return false;
        }
        buffer.limit(length);
        final DirectSlice slice = new DirectSlice(buffer, length);
        try {
            reusedReadOptions =
                    RocksDBOperationUtils.copyForPrefixBoundedIterators(readOptions, slice);
        } catch (RuntimeException | Error e) {
            IOUtils.closeQuietly(slice);
            throw e;
        }
        reusedBoundSlice = slice;
        reusedBound = buffer;
        return true;
    }

    @VisibleForTesting
    boolean isReusedBoundInUse() {
        return boundOwner != null;
    }

    @VisibleForTesting
    @Nullable
    DirectSlice getReusedBoundSlice() {
        return reusedBoundSlice;
    }

    @VisibleForTesting
    @Nullable
    ReadOptions getReusedReadOptions() {
        return reusedReadOptions;
    }

    /**
     * Closes the factory. An iterator that still owns the reused bound keeps the bound and the
     * cached read options until that iterator is closed.
     */
    @Override
    public void close() {
        closed = true;
        if (boundOwner == null) {
            IOUtils.closeQuietly(reusedReadOptions);
            IOUtils.closeQuietly(reusedBoundSlice);
            reusedReadOptions = null;
            reusedBoundSlice = null;
            reusedBound = null;
        }
    }

    /**
     * A {@link RocksIteratorWrapper} that tracks how long its iterator uses the reused bound and
     * the cached read options of the factory, which creates and closes both. Closing this iterator
     * frees them for the next scan, or lets the factory close them if it has been closed in the
     * meantime.
     */
    private final class ReusedBoundIterator extends RocksIteratorWrapper {
        private ReusedBoundIterator(RocksIterator iterator) {
            super(iterator);
        }

        @Override
        public void close() {
            if (boundOwner != this) {
                // Closed before. Another iterator may own the bound by now.
                return;
            }
            try {
                super.close();
            } finally {
                boundOwner = null;
                if (closed) {
                    PrefixBoundedIteratorFactory.this.close();
                }
            }
        }
    }
}
