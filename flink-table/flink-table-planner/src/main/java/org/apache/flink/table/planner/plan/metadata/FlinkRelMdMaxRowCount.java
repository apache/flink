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

package org.apache.flink.table.planner.plan.metadata;

import org.apache.flink.table.planner.plan.nodes.calcite.WindowAggregate;

import org.apache.calcite.rel.metadata.BuiltInMetadata;
import org.apache.calcite.rel.metadata.ReflectiveRelMetadataProvider;
import org.apache.calcite.rel.metadata.RelMdMaxRowCount;
import org.apache.calcite.rel.metadata.RelMetadataProvider;
import org.apache.calcite.rel.metadata.RelMetadataQuery;

/**
 * A metadata handler for {@link BuiltInMetadata.MaxRowCount}, which adds {@link WindowAggregate} to
 * {@link RelMdMaxRowCount}.
 */
public class FlinkRelMdMaxRowCount extends RelMdMaxRowCount {

    public static final RelMetadataProvider SOURCE =
            ReflectiveRelMetadataProvider.reflectiveSource(
                    new FlinkRelMdMaxRowCount(), BuiltInMetadata.MaxRowCount.Handler.class);

    private FlinkRelMdMaxRowCount() {}

    /**
     * A group window aggregate emits a row per window, even if its group set, which doesn't contain
     * the window, is empty. The row count of the input is no upper bound either, because a row can
     * belong to several hopping windows.
     */
    public Double getMaxRowCount(WindowAggregate rel, RelMetadataQuery mq) {
        return Double.POSITIVE_INFINITY;
    }
}
