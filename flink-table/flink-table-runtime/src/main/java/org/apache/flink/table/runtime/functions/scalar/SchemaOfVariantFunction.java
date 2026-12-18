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
import org.apache.flink.table.api.TableRuntimeException;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.functions.SpecializedFunction.SpecializedContext;
import org.apache.flink.table.runtime.functions.VariantSchema;
import org.apache.flink.types.variant.Variant;
import org.apache.flink.types.variant.VariantTypeException;

import javax.annotation.Nullable;

/** Implementation of {@link BuiltInFunctionDefinitions#SCHEMA_OF_VARIANT}. */
@Internal
public final class SchemaOfVariantFunction extends BuiltInScalarFunction {

    public SchemaOfVariantFunction(SpecializedContext context) {
        super(BuiltInFunctionDefinitions.SCHEMA_OF_VARIANT, context);
    }

    public @Nullable StringData eval(final @Nullable Variant variant) {
        if (variant == null) {
            return null;
        }
        try {
            return StringData.fromString(VariantSchema.of(variant).toString());
        } catch (VariantTypeException e) {
            throw new TableRuntimeException(
                    "Cannot derive the schema of a VARIANT value whose binary encoding is "
                            + "malformed or uses an unknown type.",
                    e);
        }
    }
}
