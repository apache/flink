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

package org.apache.flink.connector.base.source.hybrid;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link HybridSourceEnumeratorStateSerializer}. */
class HybridSourceEnumeratorStateSerializerTest {

    private final HybridSourceEnumeratorStateSerializer serializer =
            new HybridSourceEnumeratorStateSerializer();

    @Test
    void testSerialization() throws Exception {
        Map<Integer, List<HybridSourceSplit>> pendingSplits = new HashMap<>();
        pendingSplits.put(
                0,
                Arrays.asList(
                        new HybridSourceSplit(0, new byte[] {1, 2}, 3, "a"),
                        new HybridSourceSplit(1, new byte[] {4}, 5, "b")));
        pendingSplits.put(
                2, Collections.singletonList(new HybridSourceSplit(1, new byte[0], 0, "c")));

        byte[] serialized =
                serializer.serialize(
                        new HybridSourceEnumeratorState(2, new byte[] {7, 8}, 9, pendingSplits));
        HybridSourceEnumeratorState state =
                serializer.deserialize(serializer.getVersion(), serialized);

        assertThat(state.getCurrentSourceIndex()).isEqualTo(2);
        assertThat(state.getWrappedState()).containsExactly(7, 8);
        assertThat(state.getWrappedStateSerializerVersion()).isEqualTo(9);
        assertThat(state.getPendingSplits())
                .usingRecursiveComparison()
                .ignoringAllOverriddenEquals()
                .isEqualTo(pendingSplits);
        assertThatThrownBy(() -> serializer.deserialize(2, serialized))
                .isInstanceOf(IOException.class);
    }

    @Test
    void testDeserializeVersion0() throws Exception {
        byte[] serialized =
                ByteBuffer.allocate(14)
                        .putInt(1)
                        .putInt(9)
                        .putInt(2)
                        .put(new byte[] {7, 8})
                        .array();

        HybridSourceEnumeratorState state = serializer.deserialize(0, serialized);

        assertThat(state.getCurrentSourceIndex()).isEqualTo(1);
        assertThat(state.getWrappedState()).containsExactly(7, 8);
        assertThat(state.getWrappedStateSerializerVersion()).isEqualTo(9);
        assertThat(state.getPendingSplits()).isEmpty();
    }
}
