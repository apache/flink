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

import org.apache.flink.api.common.errors.FlinkError;
import org.apache.flink.api.common.errors.FlinkError.Parameter;

import javax.annotation.Nullable;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Shared by {@link FlinkRuntimeException} and {@link FlinkException} for exceptions of errors. */
final class FlinkThrowableUtils {

    /**
     * Returns the formatted template of the error.
     *
     * @throws IllegalArgumentException with the given cause if the error is null or isn't an enum
     *     constant, or if the arguments don't match the parameters of the error
     */
    static String formatMessage(
            FlinkError error, @Nullable Throwable cause, @Nullable Object[] arguments) {
        if (error == null) {
            throw new IllegalArgumentException("Error must not be null.", cause);
        }
        if (!(error instanceof Enum)) {
            throw new IllegalArgumentException(
                    String.format(
                            "Error '%s' must be an enum constant, but is a %s.",
                            error.name(), error.getClass().getName()),
                    cause);
        }
        final List<Object> argumentList = toArgumentList(arguments);
        try {
            error.validateArguments(argumentList);
        } catch (IllegalArgumentException e) {
            // Keep the cause. If the caller passes wrong arguments while reporting another
            // exception, that exception would otherwise be lost.
            throw new IllegalArgumentException(e.getMessage(), cause);
        }
        return error.format(argumentList);
    }

    /** Returns the arguments by parameter name, for arguments that match the parameters. */
    static Map<String, Object> toArgumentMap(FlinkError error, @Nullable Object[] arguments) {
        final List<Parameter> parameters = error.getParameters();
        final List<Object> argumentList = toArgumentList(arguments);
        final Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < parameters.size(); i++) {
            map.put(parameters.get(i).getName(), argumentList.get(i));
        }
        return Collections.unmodifiableMap(map);
    }

    /**
     * Returns the varargs as a list that can contain null. Java passes a single literal {@code
     * null} as a null array, which stands for one null argument.
     */
    private static List<Object> toArgumentList(@Nullable Object[] arguments) {
        return arguments == null ? Collections.singletonList(null) : Arrays.asList(arguments);
    }

    private FlinkThrowableUtils() {}
}
