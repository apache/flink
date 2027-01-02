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

package org.apache.flink.util;

import org.apache.flink.annotation.Public;
import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.errors.FlinkError;
import org.apache.flink.api.common.errors.FlinkThrowable;

import javax.annotation.Nullable;

import java.util.Map;
import java.util.Optional;

/**
 * Base class of all Flink-specific unchecked exceptions.
 *
 * <p>An exception created from a {@link FlinkError} carries the error and its arguments, see {@link
 * FlinkThrowable}.
 *
 * @see FlinkError FlinkError, for how to declare, throw and handle errors
 */
@Public
public class FlinkRuntimeException extends RuntimeException implements FlinkThrowable {

    private static final long serialVersionUID = 193141189399279147L;

    private final @Nullable FlinkError error;

    // Null without an error, and when deserialized from a stream without this field.
    private final @Nullable Map<String, Object> errorArgs;

    /**
     * Creates a new Exception with the given message and null as the cause.
     *
     * <p>This constructor is soft-deprecated: it stays supported, but new code should use {@link
     * #FlinkRuntimeException(FlinkError, Object...)}, so that the exception carries a {@link
     * FlinkError}.
     *
     * @param message The exception message
     */
    public FlinkRuntimeException(String message) {
        super(message);
        this.error = null;
        this.errorArgs = null;
    }

    /**
     * Creates a new exception with a null message and the given cause.
     *
     * <p>This constructor is soft-deprecated: it stays supported, but new code should use {@link
     * #FlinkRuntimeException(FlinkError, Throwable, Object...)}, so that the exception carries a
     * {@link FlinkError}.
     *
     * @param cause The exception that caused this exception
     */
    public FlinkRuntimeException(Throwable cause) {
        super(cause);
        this.error = null;
        this.errorArgs = null;
    }

    /**
     * Creates a new exception with the given message and cause.
     *
     * <p>This constructor is soft-deprecated: it stays supported, but new code should use {@link
     * #FlinkRuntimeException(FlinkError, Throwable, Object...)}, so that the exception carries a
     * {@link FlinkError}.
     *
     * @param message The exception message
     * @param cause The exception that caused this exception
     */
    public FlinkRuntimeException(String message, Throwable cause) {
        super(message, cause);
        this.error = null;
        this.errorArgs = null;
    }

    /**
     * Creates a new exception for the given {@link FlinkError}, with the formatted template of the
     * error as the message and null as the cause.
     *
     * @param error The error
     * @param arguments The arguments for the parameters of the error, in declaration order. They
     *     can be null. If the first of several arguments is a literal null, cast it to its type,
     *     because Java otherwise takes it as the cause.
     * @throws IllegalArgumentException if the error isn't an enum constant or the arguments don't
     *     match the parameters of the error
     * @see FlinkError FlinkError, for how to declare, throw and handle errors
     */
    public FlinkRuntimeException(FlinkError error, Object... arguments) {
        this(error, null, arguments);
    }

    /**
     * Creates a new exception for the given {@link FlinkError}, with the formatted template of the
     * error as the message and the given cause.
     *
     * @param error The error
     * @param cause The exception that caused this exception
     * @param arguments The arguments for the parameters of the error, in declaration order. They
     *     can be null.
     * @throws IllegalArgumentException if the error isn't an enum constant or the arguments don't
     *     match the parameters of the error
     * @see FlinkError FlinkError, for how to declare, throw and handle errors
     */
    public FlinkRuntimeException(FlinkError error, @Nullable Throwable cause, Object... arguments) {
        super(FlinkThrowableUtils.formatMessage(error, cause, arguments), cause);
        this.error = error;
        this.errorArgs = FlinkThrowableUtils.toArgumentMap(error, arguments);
    }

    @PublicEvolving
    @Override
    public Optional<FlinkError> getError() {
        return Optional.ofNullable(error);
    }

    @PublicEvolving
    @Override
    public Map<String, Object> getErrorArgs() {
        return errorArgs == null ? Map.of() : errorArgs;
    }
}
