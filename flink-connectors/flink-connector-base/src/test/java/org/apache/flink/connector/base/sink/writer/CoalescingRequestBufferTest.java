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

package org.apache.flink.connector.base.sink.writer;

import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.Comparator;

import static org.assertj.core.api.Assertions.assertThat;

class CoalescingRequestBufferTest {
    private final CoalescingRequestBuffer<String, Character> buffer = newBuffer();

    private static CoalescingRequestBuffer<String, Character> newBuffer() {
        return new CoalescingRequestBuffer<>(
                s -> s.charAt(0), Comparator.comparingInt(s -> Integer.parseInt(s.substring(1))));
    }

    @Test
    void replacesPendingWritesWithoutReorderingKeys() {
        RequestEntryWrapper<String> latest = new RequestEntryWrapper<>("A10", 3);
        RequestEntryWrapper<String> other = new RequestEntryWrapper<>("B1", 2);
        buffer.add(new RequestEntryWrapper<>("A1", 2), false);
        buffer.add(other, false);
        buffer.add(latest, false);
        assertThat(buffer.size()).isEqualTo(2);
        assertThat(buffer.totalSizeInBytes()).isEqualTo(5);
        assertThat(buffer.peek()).isSameAs(latest);
        assertThat(buffer.poll()).isSameAs(latest);
        assertThat(buffer.totalSizeInBytes()).isEqualTo(2);
        assertThat(buffer.poll()).isSameAs(other);
        assertThat(buffer.peek()).isNull();
        assertThat(buffer.poll()).isNull();
        assertThat(buffer.totalSizeInBytes()).isZero();
    }

    @Test
    void comparesRetriesByVersionAndIsolatesSnapshots() {
        RequestEntryWrapper<String> current = new RequestEntryWrapper<>("A2", 2);
        buffer.add(current, false);
        buffer.add(new RequestEntryWrapper<>("A1", 10), true);
        buffer.add(new RequestEntryWrapper<>("A2", 10), true);
        assertThat(buffer.totalSizeInBytes()).isEqualTo(2);
        Collection<RequestEntryWrapper<String>> snapshot = buffer.getBufferedState();
        RequestEntryWrapper<String> newer = new RequestEntryWrapper<>("A3", 1);
        buffer.add(newer, true);
        assertThat(buffer.poll()).isSameAs(newer);
        assertThat(snapshot).containsExactly(current);
        assertThat(buffer.isEmpty()).isTrue();
    }

    @Test
    void prioritizesRetriesWithoutDisplacingNewerPendingWrites() {
        RequestEntryWrapper<String> first = new RequestEntryWrapper<>("C1", 2);
        RequestEntryWrapper<String> newer = new RequestEntryWrapper<>("B2", 2);
        RequestEntryWrapper<String> retry = new RequestEntryWrapper<>("A1", 2);
        buffer.add(first, false);
        buffer.add(newer, false);

        // AsyncSinkWriter reinserts failed requests [A1, B1] in reverse order.
        buffer.add(new RequestEntryWrapper<>("B1", 5), true);
        buffer.add(retry, true);

        assertThat(buffer.totalSizeInBytes()).isEqualTo(6);
        assertThat(buffer.poll()).isSameAs(retry);
        assertThat(buffer.poll()).isSameAs(first);
        assertThat(buffer.poll()).isSameAs(newer);
        assertThat(buffer.isEmpty()).isTrue();
    }

    @Test
    void restoresPrioritizedKeysInDrainOrder() {
        RequestEntryWrapper<String> first = new RequestEntryWrapper<>("A1", 2);
        RequestEntryWrapper<String> retry = new RequestEntryWrapper<>("B3", 2);
        buffer.add(first, false);
        buffer.add(new RequestEntryWrapper<>("B2", 2), false);
        buffer.add(retry, true);
        assertThat(buffer.getBufferedState()).containsExactly(retry, first);
        CoalescingRequestBuffer<String, Character> restored = newBuffer();
        buffer.getBufferedState().forEach(entry -> restored.add(entry, false));
        RequestEntryWrapper<String> latest = new RequestEntryWrapper<>("B10", 3);
        restored.add(latest, false);
        restored.add(retry, true);
        assertThat(restored.totalSizeInBytes()).isEqualTo(5);
        assertThat(restored.poll()).isSameAs(latest);
        assertThat(restored.poll()).isSameAs(first);
        assertThat(restored.isEmpty()).isTrue();
    }
}
