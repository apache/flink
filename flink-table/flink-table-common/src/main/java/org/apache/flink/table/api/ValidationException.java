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

package org.apache.flink.table.api;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.errors.FlinkError;
import org.apache.flink.util.FlinkRuntimeException;

import javax.annotation.Nullable;

/**
 * Exception for all errors occurring during validation phase.
 *
 * <p>This exception indicates that the user did something wrong.
 */
@PublicEvolving
public class ValidationException extends FlinkRuntimeException {

    // The value that Java computes for this class in Flink 2.3, for compatibility.
    private static final long serialVersionUID = -6120834944361151343L;

    /**
     * Creates an exception with a free-text message and a cause.
     *
     * <p>This constructor is soft-deprecated: it stays supported, but new code should use {@link
     * #ValidationException(FlinkError, Throwable, Object...)}, so that the exception carries a
     * {@link FlinkError}.
     */
    public ValidationException(String message, Throwable cause) {
        super(message, cause);
    }

    /**
     * Creates an exception with a free-text message.
     *
     * <p>This constructor is soft-deprecated: it stays supported, but new code should use {@link
     * #ValidationException(FlinkError, Object...)}, so that the exception carries a {@link
     * FlinkError}.
     */
    public ValidationException(String message) {
        super(message);
    }

    /**
     * Creates an exception for the given {@link FlinkError}, such as a {@link TableError}.
     *
     * @see FlinkRuntimeException#FlinkRuntimeException(FlinkError, Object...)
     */
    public ValidationException(FlinkError error, Object... arguments) {
        super(error, arguments);
    }

    /**
     * Creates an exception for the given {@link FlinkError}, such as a {@link TableError}, with a
     * cause.
     *
     * @see FlinkRuntimeException#FlinkRuntimeException(FlinkError, Throwable, Object...)
     */
    public ValidationException(FlinkError error, @Nullable Throwable cause, Object... arguments) {
        super(error, cause, arguments);
    }
}
