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

package org.apache.flink.api.common.errors;

import org.apache.flink.annotation.PublicEvolving;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * A throwable that can carry a {@link FlinkError}. Implemented by {@code FlinkRuntimeException},
 * {@code FlinkException} and their subclasses.
 *
 * <p>A throwable created from an error and its arguments has the error's formatted template as its
 * detail message. A throwable created with a free-text message has no error.
 *
 * @see FlinkError FlinkError, for how to declare, throw and handle errors
 */
@PublicEvolving
public interface FlinkThrowable {

    /** The replacement of sensitive content in {@link #getRedactedMessage()}. */
    String REDACTED = "<redacted>";

    /** The error, or empty if the throwable was created with a free-text message. */
    Optional<FlinkError> getError();

    /**
     * The type-validated arguments by parameter name, in declaration order. Arguments can be null.
     * Empty without an error.
     */
    Map<String, Object> getErrorArgs();

    /**
     * Returns the argument of the given parameter, which can be null.
     *
     * <p>Assign the result to a variable of the parameter's type, or give the type explicitly, such
     * as in {@code e.<String>getErrorArg("option")}. Otherwise Java infers a type from the
     * surrounding call, which can fail with a {@link ClassCastException}.
     *
     * @throws IllegalArgumentException if the error has no parameter with the given name, or if
     *     there is no error
     */
    @Nullable
    @SuppressWarnings("unchecked")
    default <T> T getErrorArg(String name) {
        final Map<String, Object> arguments = getErrorArgs();
        if (!arguments.containsKey(name)) {
            throw new IllegalArgumentException(
                    String.format("The throwable has no argument for parameter '%s'.", name));
        }
        return (T) arguments.get(name);
    }

    /** The detail message, see {@link Throwable#getMessage()}. */
    String getMessage();

    /**
     * The detail message with the arguments of sensitive parameters replaced by {@link #REDACTED}.
     * Meant for logs.
     *
     * <p>Without an error, the message is free text that can contain user data anywhere, so the
     * whole message is {@link #REDACTED}. If the arguments don't match the parameters of the error,
     * the message is the name of the error followed by {@link #REDACTED}.
     *
     * <p>The stack trace and {@link Throwable#toString()} still contain the full message, and
     * causes have their own messages. So don't pass the throwable itself to the logger where user
     * data must not appear.
     */
    default String getRedactedMessage() {
        final Optional<FlinkError> error = getError();
        if (error.isEmpty()) {
            return REDACTED;
        }
        if (!argumentsMatch(error.get())) {
            return error.get().name() + ": " + REDACTED;
        }
        return error.get().formatRedacted(new ArrayList<>(getErrorArgs().values()), REDACTED);
    }

    /**
     * Whether the arguments match the parameters in name, order and type. They can differ if the
     * throwable was serialized by a version with other parameters. Matching the arguments by
     * position could then print a sensitive one.
     */
    private boolean argumentsMatch(FlinkError error) {
        final List<String> parameterNames =
                error.getParameters().stream()
                        .map(FlinkError.Parameter::getName)
                        .collect(Collectors.toList());
        if (!parameterNames.equals(new ArrayList<>(getErrorArgs().keySet()))) {
            return false;
        }
        try {
            error.validateArguments(new ArrayList<>(getErrorArgs().values()));
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    /** The cause, see {@link Throwable#getCause()}. */
    @Nullable
    Throwable getCause();

    /** Whether this throwable carries the given error. */
    default boolean is(FlinkError expected) {
        return getError().map(error -> error == expected).orElse(false);
    }

    /** Whether this throwable or one of its causes carries the given error. */
    default boolean containsCause(FlinkError expected) {
        return findCause(expected).isPresent();
    }

    /**
     * Returns the first throwable that carries the given error, starting with this throwable and
     * following its causes.
     */
    default Optional<FlinkThrowable> findCause(FlinkError expected) {
        return is(expected) ? Optional.of(this) : FlinkThrowable.findCause(getCause(), expected);
    }

    /** Returns the given throwable as a {@link FlinkThrowable}, or empty if it isn't one. */
    static Optional<FlinkThrowable> get(@Nullable Throwable throwable) {
        return throwable instanceof FlinkThrowable
                ? Optional.of((FlinkThrowable) throwable)
                : Optional.empty();
    }

    /**
     * Returns the given throwable as a {@link FlinkThrowable} if it carries the given error, or
     * empty otherwise.
     */
    static Optional<FlinkThrowable> get(@Nullable Throwable throwable, FlinkError expected) {
        return get(throwable).filter(flinkThrowable -> flinkThrowable.is(expected));
    }

    /**
     * Returns the first throwable that carries the given error, starting with the given throwable
     * and following its causes.
     *
     * <p>The error of an exception in a {@code SerializedThrowable} isn't found. Deserialize it
     * with {@code SerializedThrowable#deserializeError(ClassLoader)} first.
     */
    static Optional<FlinkThrowable> findCause(@Nullable Throwable throwable, FlinkError expected) {
        final Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        Throwable current = throwable;
        while (current != null && visited.add(current)) {
            final Optional<FlinkThrowable> found = get(current, expected);
            if (found.isPresent()) {
                return found;
            }
            current = current.getCause();
        }
        return Optional.empty();
    }

    /** Returns the given throwable as a {@link FlinkThrowable}, or rethrows it if it isn't one. */
    static <E extends Throwable> FlinkThrowable getOrThrow(E throwable) throws E {
        return get(throwable).orElseThrow(() -> throwable);
    }

    /**
     * Returns the given throwable as a {@link FlinkThrowable} if it carries the given error, or
     * rethrows it otherwise.
     */
    static <E extends Throwable> FlinkThrowable getOrThrow(E throwable, FlinkError expected)
            throws E {
        return get(throwable, expected).orElseThrow(() -> throwable);
    }

    /**
     * Returns the first throwable that carries the given error, starting with the given throwable
     * and following its causes, or rethrows the given throwable if there is none.
     */
    static <E extends Throwable> FlinkThrowable findCauseOrThrow(E throwable, FlinkError expected)
            throws E {
        return findCause(throwable, expected).orElseThrow(() -> throwable);
    }
}
