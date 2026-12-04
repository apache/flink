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

import org.apache.flink.table.api.TableRuntimeException;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.types.inference.CallContext;
import org.apache.flink.table.utils.SimplePath;
import org.apache.flink.types.variant.Variant;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Optional;

/**
 * The path argument of a VARIANT function, such as the {@code path} of {@code VARIANT_GET(variant,
 * path)}.
 *
 * <p>A literal path is parsed once, when the function is created. A path that is not a literal is
 * parsed when the function runs. The last such path is kept, so a path that stays the same from row
 * to row is parsed once.
 */
final class VariantPathArgument implements Serializable {

    private static final long serialVersionUID = 1L;

    private final @Nullable SimplePath literalPath;

    private final boolean nullOnMalformedPath;

    private transient @Nullable BinaryStringData lastPathString;

    private transient @Nullable SimplePath lastPath;

    private transient @Nullable ValidationException lastPathError;

    /**
     * @param pos the position of the path in the call
     * @param nullOnMalformedPath whether a malformed path that is not a literal gives {@code NULL}
     *     instead of an error
     */
    VariantPathArgument(
            final CallContext callContext, final int pos, final boolean nullOnMalformedPath) {
        this.literalPath = parseLiteralPath(callContext, pos);
        this.nullOnMalformedPath = nullOnMalformedPath;
    }

    /**
     * Returns the parsed path, or {@code null} for a malformed path if malformed paths give {@code
     * NULL}.
     *
     * @throws TableRuntimeException if the path is malformed and malformed paths don't give {@code
     *     NULL}
     */
    @Nullable
    SimplePath get(final StringData path) {
        if (literalPath != null) {
            return literalPath;
        }
        if (!path.equals(lastPathString)) {
            lastPathString = ((BinaryStringData) path).copy();
            try {
                lastPath = SimplePath.parse(path.toString());
                lastPathError = null;
            } catch (ValidationException e) {
                lastPath = null;
                lastPathError = e;
            }
        }
        if (lastPathError != null && !nullOnMalformedPath) {
            throw new TableRuntimeException(lastPathError.getMessage(), lastPathError);
        }
        return lastPath;
    }

    /** Returns the value at the path, or {@code null} if the path points at nothing. */
    static @Nullable Variant navigate(final Variant variant, final SimplePath path) {
        Variant current = variant;
        for (final SimplePath.Step step : path.getSteps()) {
            if (step.isField()) {
                current = current.isObject() ? current.getField(step.getFieldName()) : null;
            } else {
                current = current.isArray() ? current.getElement(step.getIndex()) : null;
            }
            if (current == null) {
                return null;
            }
        }
        return current;
    }

    /**
     * Returns the literal path, or {@code null} to parse the path of each row.
     *
     * <p>The input strategy rejects a malformed literal path. A path that becomes a literal only
     * during optimization, such as a constant column of a view, skips that check, so a malformed
     * one is left to the rules for a path that is not a literal.
     */
    private static @Nullable SimplePath parseLiteralPath(
            final CallContext callContext, final int pos) {
        if (!callContext.isArgumentLiteral(pos)) {
            return null;
        }
        final Optional<String> path = callContext.getArgumentValue(pos, String.class);
        if (path.isEmpty()) {
            return null;
        }
        try {
            return SimplePath.parse(path.get());
        } catch (ValidationException e) {
            return null;
        }
    }
}
