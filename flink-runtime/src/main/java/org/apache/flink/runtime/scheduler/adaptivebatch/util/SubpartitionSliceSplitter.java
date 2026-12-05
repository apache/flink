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
import org.apache.flink.util.CollectionUtil;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * Splits subpartition slices into contiguous ranges, filling each range up to a data volume limit.
 * It reads the slices once, so that splitting with many limits stays cheap.
 */
final class SubpartitionSliceSplitter {

    private final int numSlices;

    /** The data volume of each slice, by input type. */
    private final long[][] dataBytes;

    /** For each slice, the last earlier index of an equal slice of the same type, or -1. */
    private final int[][] previousIndexes;

    /** The data volume of each index, summed over the input types. */
    private final long[] indexBytes;

    /** For each index, the largest previous index of its slices. */
    private final int[] maxPreviousIndexes;

    SubpartitionSliceSplitter(
            Map<Integer, List<SubpartitionSlice>> subpartitionSlices, int numSlices) {
        this.numSlices = numSlices;
        this.dataBytes = new long[subpartitionSlices.size()][numSlices];
        this.previousIndexes = new int[subpartitionSlices.size()][numSlices];
        this.indexBytes = new long[numSlices];
        this.maxPreviousIndexes = new int[numSlices];
        Arrays.fill(maxPreviousIndexes, -1);
        int type = 0;
        for (List<SubpartitionSlice> slices : subpartitionSlices.values()) {
            Map<SubpartitionSlice, Integer> lastIndexes =
                    CollectionUtil.newHashMapWithExpectedSize(numSlices);
            for (int i = 0; i < numSlices; ++i) {
                dataBytes[type][i] = slices.get(i).getDataBytes();
                Integer lastIndex = lastIndexes.put(slices.get(i), i);
                previousIndexes[type][i] = lastIndex == null ? -1 : lastIndex;
                indexBytes[i] += dataBytes[type][i];
                maxPreviousIndexes[i] = Math.max(maxPreviousIndexes[i], previousIndexes[type][i]);
            }
            ++type;
        }
    }

    int computeParallelism(long limit) {
        return split(limit, null);
    }

    List<IndexRange> computeRanges(long limit) {
        List<IndexRange> ranges = new ArrayList<>();
        split(limit, ranges);
        return ranges;
    }

    private int split(long limit, @Nullable List<IndexRange> ranges) {
        int count = 1;
        long accumulatedSize = 0;
        int startIndex = 0;
        for (int i = 0; i < numSlices; ++i) {
            long currentSize = indexBytes[i];
            // A slice that already occurs in the current range adds no data volume.
            long currentSizeDeduplicated = currentSize;
            if (maxPreviousIndexes[i] >= startIndex) {
                for (int type = 0; type < dataBytes.length; ++type) {
                    if (previousIndexes[type][i] >= startIndex) {
                        currentSizeDeduplicated -= dataBytes[type][i];
                    }
                }
            }
            if (i == startIndex || accumulatedSize + currentSizeDeduplicated <= limit) {
                accumulatedSize += currentSizeDeduplicated;
            } else {
                if (ranges != null) {
                    ranges.add(new IndexRange(startIndex, i - 1));
                }
                ++count;
                startIndex = i;
                accumulatedSize = currentSize;
            }
        }
        if (ranges != null) {
            ranges.add(new IndexRange(startIndex, numSlices - 1));
        }
        return count;
    }
}
