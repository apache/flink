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
import org.apache.flink.table.api.internal.TableConfigValidation;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.utils.FromVariantConverter;
import org.apache.flink.table.functions.BuiltInFunctionDefinition;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.functions.SpecializedFunction.SpecializedContext;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.utils.SimplePath;
import org.apache.flink.types.variant.Variant;

import javax.annotation.Nullable;

/**
 * Implementation of {@link BuiltInFunctionDefinitions#VARIANT_GET}.
 *
 * <p>A path that points at nothing gives {@code NULL}: a missing field, an index past the end, a
 * field of a non-object or an element of a non-array. The value found is cast to the result type
 * the way {@code CAST} does, so a variant null becomes {@code NULL} unless the result is a {@code
 * VARIANT}.
 */
@Internal
public class VariantGetFunction extends BuiltInScalarFunction {

    private static final int ARG_PATH = 1;

    private final boolean isTry;

    private final VariantPathArgument pathArgument;

    // Null when the result is a VARIANT, which needs no cast.
    private final @Nullable FromVariantConverter converter;

    private final String targetTypeName;

    public VariantGetFunction(SpecializedContext context) {
        this(BuiltInFunctionDefinitions.VARIANT_GET, context, false);
    }

    VariantGetFunction(
            BuiltInFunctionDefinition definition, SpecializedContext context, boolean isTry) {
        super(definition, context);
        this.isTry = isTry;
        this.pathArgument = new VariantPathArgument(context.getCallContext(), ARG_PATH, isTry);
        final LogicalType outputType = getOutputDataType().getLogicalType();
        this.converter =
                outputType.is(LogicalTypeRoot.VARIANT)
                        ? null
                        : FromVariantConverter.create(
                                outputType,
                                TableConfigValidation.getLocalTimeZone(context.getConfiguration()));
        this.targetTypeName = outputType.asSummaryString();
    }

    public @Nullable Object eval(@Nullable Variant variant, @Nullable StringData path) {
        return eval(variant, path, null);
    }

    public @Nullable Object eval(
            @Nullable Variant variant, @Nullable StringData path, @Nullable StringData type) {
        // The type only matters for planning, where it defines the output type.
        if (variant == null || path == null) {
            return null;
        }
        final SimplePath simplePath = pathArgument.get(path);
        if (simplePath == null) {
            return null;
        }
        final Variant value = VariantPathArgument.navigate(variant, simplePath);
        if (value == null || converter == null) {
            return value;
        }
        try {
            if (FromVariantConverter.isVariantNull(value)) {
                return null;
            }
            return converter.convert(value);
        } catch (RuntimeException e) {
            if (isTry) {
                return null;
            }
            throw new TableRuntimeException(
                    String.format(
                            "Failed to cast the VARIANT value at path '%s' to %s: %s",
                            simplePath, targetTypeName, e.getMessage()),
                    e);
        }
    }
}
