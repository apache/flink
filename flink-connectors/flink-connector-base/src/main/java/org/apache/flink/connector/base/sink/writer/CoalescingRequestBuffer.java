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

package org.apache.flink.connector.base.sink.writer;

import org.apache.flink.annotation.PublicEvolving;

import java.io.Serializable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/**
 * Buffers the highest version of each pending key in first-key insertion order. Retries compete by
 * version and move to the front when accepted. Equal versions must represent equivalent writes.
 *
 * <p>Use only for full upserts to destinations that reject stale versions. Once polled, a key's
 * version is forgotten, so concurrent requests, retries and recovery can still reorder writes.
 * Sinks must treat a stale-version rejection as success, because retrying it can never succeed.
 * Batch counts and byte limits apply to retained entries.
 *
 * @param <T> request type
 * @param <K> stable key type
 */
@PublicEvolving
public final class CoalescingRequestBuffer<T extends Serializable, K> implements RequestBuffer<T> {
    private final Map<K, RequestEntryWrapper<T>> pending = new HashMap<>();
    private final Deque<K> order = new ArrayDeque<>();
    private final Function<T, K> keyExtractor;
    private final Comparator<T> versionOrder;
    private long bytes;

    /**
     * Creates an empty buffer for versioned upserts.
     *
     * @param keyExtractor extracts a non-null key whose equality and hash code must remain stable
     *     while buffered
     * @param versionOrder compares requests for the same key, with greater values representing
     *     newer writes
     */
    public CoalescingRequestBuffer(Function<T, K> keyExtractor, Comparator<T> versionOrder) {
        this.keyExtractor = Objects.requireNonNull(keyExtractor);
        this.versionOrder = Objects.requireNonNull(versionOrder);
    }

    @Override
    public void add(RequestEntryWrapper<T> entry, boolean prioritize) {
        T request = entry.getRequestEntry();
        K key = Objects.requireNonNull(keyExtractor.apply(request));
        RequestEntryWrapper<T> previous = pending.get(key);
        if (previous != null) {
            if (versionOrder.compare(request, previous.getRequestEntry()) <= 0) {
                return;
            }
            bytes -= previous.getSize();
        }
        if (prioritize) {
            if (previous != null) {
                order.remove(key);
            }
            order.addFirst(key);
        } else if (previous == null) {
            order.addLast(key);
        }
        pending.put(key, entry);
        bytes += entry.getSize();
    }

    @Override
    public RequestEntryWrapper<T> poll() {
        if (isEmpty()) {
            return null;
        }
        RequestEntryWrapper<T> entry = pending.remove(order.removeFirst());
        bytes -= entry.getSize();
        return entry;
    }

    @Override
    public RequestEntryWrapper<T> peek() {
        return isEmpty() ? null : pending.get(order.getFirst());
    }

    @Override
    public boolean isEmpty() {
        return pending.isEmpty();
    }

    @Override
    public int size() {
        return pending.size();
    }

    @Override
    public Collection<RequestEntryWrapper<T>> getBufferedState() {
        Collection<RequestEntryWrapper<T>> snapshot = new ArrayList<>(size());
        for (K key : order) {
            snapshot.add(pending.get(key));
        }
        return snapshot;
    }

    @Override
    public long totalSizeInBytes() {
        return bytes;
    }
}
