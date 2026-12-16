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

package org.apache.flink.runtime.operators.coordination;

import org.apache.flink.annotation.Internal;

import static org.apache.flink.util.Preconditions.checkNotNull;

/** The JSON text returned by a coordinator through the external coordinator REST endpoint. */
@Internal
public final class ExternalCoordinationResponse implements CoordinationResponse {
    private static final long serialVersionUID = 1L;

    private final String payload;

    public ExternalCoordinationResponse(String payload) {
        this.payload = checkNotNull(payload);
    }

    /**
     * Returns the response JSON text. Nonempty payloads must contain one well-formed JSON value.
     */
    public String getPayload() {
        return payload;
    }
}
