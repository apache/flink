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

package org.apache.flink.runtime.scheduler.adaptivebatch.util;

import org.apache.flink.runtime.executiongraph.IndexRange;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link SubpartitionSliceSplitter}. */
class SubpartitionSliceSplitterTest {

    private static final int NUM_RANDOM_CASES = 1000;

    @Test
    void testSplitsLikeReferenceImplementation() {
        Random random = new Random(42);
        for (int i = 0; i < NUM_RANDOM_CASES; ++i) {
            Map<Integer, List<SubpartitionSlice>> slices = createRandomSlices(random);
            int numSlices = slices.get(0).size();
            long limit = random.nextInt(100);
            List<IndexRange> expected = splitWithSets(slices, numSlices, limit);

            SubpartitionSliceSplitter splitter = new SubpartitionSliceSplitter(slices, numSlices);
            assertThat(splitter.computeRanges(limit)).containsExactlyElementsOf(expected);
            assertThat(splitter.computeParallelism(limit)).isEqualTo(expected.size());
        }
    }

    /** Reference implementation that tracks the slices of the current range in sets. */
    private static List<IndexRange> splitWithSets(
            Map<Integer, List<SubpartitionSlice>> slices, int numSlices, long limit) {
        List<IndexRange> ranges = new ArrayList<>();
        Map<Integer, Set<SubpartitionSlice>> rangeSlices = new HashMap<>();
        long accumulatedSize = 0;
        int startIndex = 0;
        for (int i = 0; i < numSlices; ++i) {
            long currentSize = 0;
            long currentSizeDeduplicated = 0;
            for (Map.Entry<Integer, List<SubpartitionSlice>> entry : slices.entrySet()) {
                SubpartitionSlice slice = entry.getValue().get(i);
                if (!rangeSlices.getOrDefault(entry.getKey(), Set.of()).contains(slice)) {
                    currentSizeDeduplicated += slice.getDataBytes();
                }
                currentSize += slice.getDataBytes();
            }
            if (i == startIndex || accumulatedSize + currentSizeDeduplicated <= limit) {
                accumulatedSize += currentSizeDeduplicated;
            } else {
                ranges.add(new IndexRange(startIndex, i - 1));
                startIndex = i;
                accumulatedSize = currentSize;
                rangeSlices.clear();
            }
            for (Map.Entry<Integer, List<SubpartitionSlice>> entry : slices.entrySet()) {
                rangeSlices
                        .computeIfAbsent(entry.getKey(), ignored -> new HashSet<>())
                        .add(entry.getValue().get(i));
            }
        }
        ranges.add(new IndexRange(startIndex, numSlices - 1));
        return ranges;
    }

    /** Some slices repeat, as the cartesian product of split subpartitions produces. */
    private static Map<Integer, List<SubpartitionSlice>> createRandomSlices(Random random) {
        int numTypes = 1 + random.nextInt(3);
        int numSlices = 1 + random.nextInt(50);
        Map<Integer, List<SubpartitionSlice>> slices = new HashMap<>();
        for (int type = 0; type < numTypes; ++type) {
            List<SubpartitionSlice> typeSlices = new ArrayList<>();
            for (int i = 0; i < numSlices; ++i) {
                if (i > 0 && random.nextInt(4) == 0) {
                    typeSlices.add(typeSlices.get(random.nextInt(i)));
                } else {
                    typeSlices.add(
                            SubpartitionSlice.createSubpartitionSlice(
                                    new IndexRange(0, 0),
                                    new IndexRange(i, i),
                                    random.nextInt(20)));
                }
            }
            slices.put(type, typeSlices);
        }
        return slices;
    }
}
