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
import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.functions.SpecializedFunction.SpecializedContext;
import org.apache.flink.types.variant.Variant;

import javax.annotation.Nullable;

import java.util.List;

/**
 * Implementation of {@link BuiltInFunctionDefinitions#VARIANT_KEYS}.
 *
 * <p>The keys come in the order the object stores them, which the Parquet Variant encoding sorts by
 * their UTF-8 bytes.
 */
@Internal
public final class VariantKeysFunction extends BuiltInScalarFunction {

    public VariantKeysFunction(SpecializedContext context) {
        super(BuiltInFunctionDefinitions.VARIANT_KEYS, context);
    }

    public @Nullable ArrayData eval(final @Nullable Variant variant) {
        if (variant == null || !variant.isObject()) {
            return null;
        }
        final List<String> names = variant.getFieldNames();
        final StringData[] keys = new StringData[names.size()];
        for (int i = 0; i < keys.length; i++) {
            keys[i] = StringData.fromString(names.get(i));
        }
        return new GenericArrayData(keys);
    }
}
