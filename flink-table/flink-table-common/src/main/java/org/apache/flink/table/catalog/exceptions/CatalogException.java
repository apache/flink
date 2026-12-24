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

package org.apache.flink.table.catalog.exceptions;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.errors.FlinkError;
import org.apache.flink.table.api.TableError;
import org.apache.flink.util.FlinkRuntimeException;

import javax.annotation.Nullable;

/** A catalog-related, runtime exception. */
@PublicEvolving
public class CatalogException extends FlinkRuntimeException {

    // The value that Java computes for this class in Flink 2.3, for compatibility.
    private static final long serialVersionUID = -7850460857654362102L;

    /**
     * Creates an exception with a free-text message.
     *
     * <p>This constructor is soft-deprecated: it stays supported, but new code should use {@link
     * #CatalogException(FlinkError, Object...)}, so that the exception carries a {@link
     * FlinkError}.
     *
     * @param message the detail message.
     */
    public CatalogException(String message) {
        super(message);
    }

    /**
     * Creates an exception with a cause.
     *
     * <p>This constructor is soft-deprecated: it stays supported, but new code should use {@link
     * #CatalogException(FlinkError, Throwable, Object...)}, so that the exception carries a {@link
     * FlinkError}.
     *
     * @param cause the cause.
     */
    public CatalogException(Throwable cause) {
        super(cause);
    }

    /**
     * Creates an exception with a free-text message and a cause.
     *
     * <p>This constructor is soft-deprecated: it stays supported, but new code should use {@link
     * #CatalogException(FlinkError, Throwable, Object...)}, so that the exception carries a {@link
     * FlinkError}.
     *
     * @param message the detail message.
     * @param cause the cause.
     */
    public CatalogException(String message, Throwable cause) {
        super(message, cause);
    }

    /**
     * Creates an exception for the given {@link FlinkError}, such as a {@link TableError}.
     *
     * @see FlinkRuntimeException#FlinkRuntimeException(FlinkError, Object...)
     */
    public CatalogException(FlinkError error, Object... arguments) {
        super(error, arguments);
    }

    /**
     * Creates an exception for the given {@link FlinkError}, such as a {@link TableError}, with a
     * cause.
     *
     * @see FlinkRuntimeException#FlinkRuntimeException(FlinkError, Throwable, Object...)
     */
    public CatalogException(FlinkError error, @Nullable Throwable cause, Object... arguments) {
        super(error, cause, arguments);
    }
}
