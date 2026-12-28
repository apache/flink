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

package org.apache.flink.runtime.rest.messages.job.coordination;

import org.apache.flink.annotation.Internal;
import org.apache.flink.runtime.rest.HttpMethodWrapper;
import org.apache.flink.runtime.rest.messages.JobIDPathParameter;
import org.apache.flink.runtime.rest.messages.OperatorUidPathParameter;
import org.apache.flink.runtime.rest.messages.RuntimeMessageHeaders;

import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpResponseStatus;

/** Message headers for external coordinator requests. */
@Internal
public final class ExternalCoordinationHeaders
        implements RuntimeMessageHeaders<
                ExternalCoordinationBody,
                ExternalCoordinationBody,
                ClientCoordinationMessageParameters> {

    private static final ExternalCoordinationHeaders INSTANCE = new ExternalCoordinationHeaders();

    private ExternalCoordinationHeaders() {}

    public static ExternalCoordinationHeaders getInstance() {
        return INSTANCE;
    }

    @Override
    public Class<ExternalCoordinationBody> getRequestClass() {
        return ExternalCoordinationBody.class;
    }

    @Override
    public Class<ExternalCoordinationBody> getResponseClass() {
        return ExternalCoordinationBody.class;
    }

    @Override
    public HttpResponseStatus getResponseStatusCode() {
        return HttpResponseStatus.OK;
    }

    @Override
    public ClientCoordinationMessageParameters getUnresolvedMessageParameters() {
        return new ClientCoordinationMessageParameters();
    }

    @Override
    public HttpMethodWrapper getHttpMethod() {
        return HttpMethodWrapper.POST;
    }

    @Override
    public boolean requiresRawPath() {
        return true;
    }

    @Override
    public boolean acceptsMultipartRequests() {
        return false;
    }

    @Override
    public String getTargetRestEndpointURL() {
        return "/jobs/:"
                + JobIDPathParameter.KEY
                + "/coordinators/:"
                + OperatorUidPathParameter.KEY
                + "/external";
    }

    @Override
    public String operationId() {
        return "deliverExternalCoordinationRequest";
    }

    @Override
    public String getDescription() {
        return "Send a JSON value to an operator coordinator addressed by its operator UID and "
                + "receive its JSON response. Both bodies can be objects, arrays, or scalars, "
                + "including null. The addressed coordinator defines their schemas. "
                + "An empty or whitespace-only request is delivered as an empty object. "
                + "An empty or whitespace-only response is returned as null. "
                + "Duplicate object keys are rejected. "
                + "The request body is bounded by rest.server.max-content-length.";
    }
}
