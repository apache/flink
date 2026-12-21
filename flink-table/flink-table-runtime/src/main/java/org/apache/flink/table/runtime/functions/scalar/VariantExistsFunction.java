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

package org.apache.flink.table.runtime.functions.scalar;

import org.apache.flink.annotation.Internal;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.functions.SpecializedFunction.SpecializedContext;
import org.apache.flink.types.variant.Variant;

import javax.annotation.Nullable;

/**
 * Implementation of {@link BuiltInFunctionDefinitions#VARIANT_EXISTS}.
 *
 * <p>A path exists if it points at a value, even a variant null. It doesn't for a missing field, an
 * index past the end, a field of a non-object or an element of a non-array.
 */
@Internal
public final class VariantExistsFunction extends BuiltInScalarFunction {

    private static final int ARG_PATH = 1;

    private final VariantPathArgument pathArgument;

    public VariantExistsFunction(SpecializedContext context) {
        super(BuiltInFunctionDefinitions.VARIANT_EXISTS, context);
        this.pathArgument = new VariantPathArgument(context.getCallContext(), ARG_PATH, false);
    }

    public @Nullable Boolean eval(
            final @Nullable Variant variant, final @Nullable StringData path) {
        if (variant == null || path == null) {
            return null;
        }
        return VariantPathArgument.navigate(variant, pathArgument.get(path)) != null;
    }
}
