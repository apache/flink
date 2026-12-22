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

/**
 * Additional metadata of a {@link FlinkError}, see {@link FlinkError#getAttributes()}.
 *
 * <p>Each attribute declares the type of its value. Values may be added in later versions.
 */
@PublicEvolving
public enum ErrorAttribute {

    /**
     * The SQLSTATE of the error, a five-character code in the format of the SQL standard, such as
     * {@code 42P01}. Several errors can have the same code.
     */
    SQLSTATE(String.class);

    private final Class<?> type;

    ErrorAttribute(Class<?> type) {
        this.type = type;
    }

    /** The type of the attribute's value. */
    public Class<?> getType() {
        return type;
    }
}
