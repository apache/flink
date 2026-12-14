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

package org.apache.flink.table.planner.plan.utils;

import org.apache.calcite.rel.RelHomogeneousShuttle;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSubQuery;

/**
 * A {@link RelHomogeneousShuttle} that also visits the {@link RexSubQuery}s in the row expressions
 * of a node, as far as the node exposes them through {@link RelNode#accept(RexShuttle)}. A
 * sub-query is rebuilt only if it changed, so a tree without changes is returned as is.
 */
public class SubQueryAwareRelShuttle extends RelHomogeneousShuttle {

    private final RexShuttle subQueryShuttle =
            new RexShuttle() {
                @Override
                public RexNode visitSubQuery(RexSubQuery subQuery) {
                    final RexSubQuery withOperands = (RexSubQuery) super.visitSubQuery(subQuery);
                    final RelNode rel = subQuery.rel.accept(SubQueryAwareRelShuttle.this);
                    return rel == subQuery.rel ? withOperands : withOperands.clone(rel);
                }
            };

    @Override
    protected RelNode visitChildren(RelNode rel) {
        return super.visitChildren(rel).accept(subQueryShuttle);
    }
}
