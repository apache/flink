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
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.IOUtils;

import org.forstdb.ColumnFamilyHandle;
import org.forstdb.DirectSlice;
import org.forstdb.ReadOptions;
import org.forstdb.RocksDB;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.nio.ByteBuffer;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.IntFunction;

/**
 * Creates the prefix-bounded iterators of asynchronous requests whose scan ends within the request,
 * such as the emptiness check and the clearing of a map, and reuses the native resources of their
 * upper bound from one scan to the next.
 *
 * <p>An iterator bounded by a key prefix needs its upper bound in a native slice and read options
 * that point to that slice. Creating and releasing both for every scan costs JNI calls and native
 * allocations, which is noticeable for a short scan. Instead, a scan takes a bound from this pool:
 * a direct buffer, a {@link DirectSlice} that points into that buffer, and read options whose upper
 * bound is that slice. The scan writes its upper bound into the buffer, and closing its iterator
 * returns the bound to the pool.
 *
 * <p>ForSt reads the upper bound through a pointer for the lifetime of the iterator, so a bound
 * belongs to one open iterator at a time. Requests run on several threads, so the pool is
 * thread-safe and holds as many bounds as scans were open at the same time.
 *
 * <p>Scans that cannot use a pooled bound get one of their own from {@link
 * ForStPrefixIterator#create}: a scan whose bound is longer than the buffer, a scan that finds no
 * idle bound once no direct memory was left for another buffer, and a scan that starts after the
 * pool was closed.
 */
final class ForStPrefixBoundPool implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(ForStPrefixBoundPool.class);

    /** Capacity of the buffer of a pooled bound. A longer bound gets a slice of its own. */
    @VisibleForTesting static final int MAX_POOLED_BOUND_LENGTH = 256;

    /** Allocates the buffer of a pooled bound. */
    private final IntFunction<ByteBuffer> boundAllocator;

    /** The bounds that no open iterator uses. */
    private final ConcurrentLinkedQueue<PooledBound> idleBounds = new ConcurrentLinkedQueue<>();

    /** Prevents retries of the direct-buffer allocation after direct memory ran out. */
    private volatile boolean directMemoryUnavailable;

    private volatile boolean closed;

    ForStPrefixBoundPool() {
        this(ByteBuffer::allocateDirect);
    }

    @VisibleForTesting
    ForStPrefixBoundPool(IntFunction<ByteBuffer> boundAllocator) {
        this.boundAllocator = boundAllocator;
    }

    /**
     * Creates an iterator over the keys of {@code columnFamilyHandle} that start with {@code
     * prefix}. The caller positions it with {@link ForStPrefixIterator#seek} and closes it before
     * the request ends, which returns its bound to the pool.
     */
    ForStPrefixIterator newIterator(
            RocksDB db, ColumnFamilyHandle columnFamilyHandle, byte[] prefix) {
        final int length = ForStOperationUtils.getPrefixEndLength(prefix);
        final PooledBound bound =
                length > 0 && length <= MAX_POOLED_BOUND_LENGTH ? takeBound() : null;
        if (bound == null) {
            // Own bound, or unbounded if the prefix has no upper bound.
            return ForStPrefixIterator.create(db, columnFamilyHandle, prefix);
        }

        try {
            bound.set(prefix, length);
            return new ForStPrefixIterator(
                    db.newIterator(columnFamilyHandle, bound.readOptions), this, bound);
        } catch (RuntimeException | Error e) {
            release(bound);
            throw e;
        }
    }

    /** Returns an idle bound or a new one, or {@code null} if the scan needs a bound of its own. */
    @Nullable
    private PooledBound takeBound() {
        if (closed) {
            return null;
        }
        final PooledBound idleBound = idleBounds.poll();
        if (idleBound != null || directMemoryUnavailable) {
            return idleBound;
        }
        final ByteBuffer buffer;
        try {
            buffer = boundAllocator.apply(MAX_POOLED_BOUND_LENGTH);
        } catch (OutOfMemoryError e) {
            if (!ExceptionUtils.isDirectOutOfMemoryError(e)) {
                throw e;
            }
            // A private ForSt slice does not use the JVM's direct-buffer allowance.
            directMemoryUnavailable = true;
            LOG.warn(
                    "No direct memory is left for the pooled upper bounds of MapState scans."
                            + " Scans of this backend that find no idle bound create their own"
                            + " bound and read options instead.");
            return null;
        }
        return new PooledBound(buffer);
    }

    /** Returns the bound of a closed iterator, or closes it if the pool is closed. */
    void release(PooledBound bound) {
        idleBounds.add(bound);
        if (closed) {
            // Covers a close() that drained the queue before this bound was added.
            closeIdleBounds();
        }
    }

    @VisibleForTesting
    int getNumberOfIdleBounds() {
        return idleBounds.size();
    }

    /**
     * Closes the pool. An iterator that is still open keeps its bound until that iterator is
     * closed.
     */
    @Override
    public void close() {
        closed = true;
        closeIdleBounds();
    }

    private void closeIdleBounds() {
        PooledBound bound;
        while ((bound = idleBounds.poll()) != null) {
            bound.close();
        }
    }

    /** The native resources of one upper bound. Used by one open iterator at a time. */
    static final class PooledBound {

        /** Holds the upper bound. Its limit is the length of that bound. */
        private final ByteBuffer buffer;

        /**
         * Native slice that points into {@link #buffer}, so a new bound is written from Java. Only
         * a change of the bound length needs a JNI call.
         */
        private final DirectSlice slice;

        /** Read options with {@link #slice} as upper bound. */
        private final ReadOptions readOptions;

        private PooledBound(ByteBuffer buffer) {
            buffer.limit(1);
            final DirectSlice slice = new DirectSlice(buffer, 1);
            try {
                this.readOptions = ForStOperationUtils.createForPrefixBoundedIterators(slice);
            } catch (RuntimeException | Error e) {
                IOUtils.closeQuietly(slice);
                throw e;
            }
            this.slice = slice;
            this.buffer = buffer;
        }

        /** Writes the upper bound of {@code prefix}, which has the given length. */
        private void set(byte[] prefix, int length) {
            if (length != buffer.limit()) {
                slice.setLength(length);
                buffer.limit(length);
            }
            buffer.rewind();
            buffer.put(prefix, 0, length - 1);
            buffer.put((byte) (prefix[length - 1] + 1));
        }

        @VisibleForTesting
        ReadOptions getReadOptions() {
            return readOptions;
        }

        private void close() {
            IOUtils.closeQuietly(readOptions);
            IOUtils.closeQuietly(slice);
        }
    }
}
