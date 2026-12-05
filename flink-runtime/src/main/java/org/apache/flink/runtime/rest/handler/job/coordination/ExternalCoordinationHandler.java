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

package org.apache.flink.runtime.rest.handler.job.coordination;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.JobID;
import org.apache.flink.runtime.messages.FlinkJobNotFoundException;
import org.apache.flink.runtime.operators.coordination.CoordinationRequestHandler;
import org.apache.flink.runtime.operators.coordination.CoordinationResponse;
import org.apache.flink.runtime.operators.coordination.ExternalCoordinationRequest;
import org.apache.flink.runtime.operators.coordination.ExternalCoordinationResponse;
import org.apache.flink.runtime.rest.handler.AbstractHandler;
import org.apache.flink.runtime.rest.handler.HandlerRequest;
import org.apache.flink.runtime.rest.handler.RestHandlerException;
import org.apache.flink.runtime.rest.handler.util.HandlerUtils;
import org.apache.flink.runtime.rest.messages.JobIDPathParameter;
import org.apache.flink.runtime.rest.messages.OperatorUidPathParameter;
import org.apache.flink.runtime.rest.messages.job.coordination.ClientCoordinationMessageParameters;
import org.apache.flink.runtime.rest.messages.job.coordination.ExternalCoordinationBody;
import org.apache.flink.runtime.rest.messages.job.coordination.ExternalCoordinationHeaders;
import org.apache.flink.runtime.webmonitor.RestfulGateway;
import org.apache.flink.runtime.webmonitor.retriever.GatewayRetriever;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.SerializedValue;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonFactory;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonParser;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.StreamReadFeature;
import org.apache.flink.shaded.netty4.io.netty.buffer.ByteBuf;
import org.apache.flink.shaded.netty4.io.netty.channel.ChannelHandlerContext;
import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpRequest;
import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpResponseStatus;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

/**
 * Routes opaque JSON requests to an operator coordinator.
 *
 * <p>A {@link CoordinationRequestHandler} serving this endpoint handles {@link
 * ExternalCoordinationRequest} on the JobMaster main thread and returns an {@link
 * ExternalCoordinationResponse} on success. The request method must return promptly. A {@link
 * RestHandlerException} controls the HTTP status, including 404 for unsupported request types. An
 * {@link IllegalArgumentException} from the coordinator reports an invalid payload as HTTP 400.
 */
@Internal
public final class ExternalCoordinationHandler
        extends AbstractHandler<
                RestfulGateway, ExternalCoordinationBody, ClientCoordinationMessageParameters> {

    private static final JsonFactory JSON_FACTORY =
            JsonFactory.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build();

    public ExternalCoordinationHandler(
            GatewayRetriever<? extends RestfulGateway> leaderRetriever,
            Duration timeout,
            Map<String, String> responseHeaders) {
        super(leaderRetriever, timeout, responseHeaders, ExternalCoordinationHeaders.getInstance());
    }

    @Override
    protected ExternalCoordinationBody parseRequest(ByteBuf content) throws RestHandlerException {
        try {
            final String payload =
                    StandardCharsets.UTF_8.newDecoder().decode(content.nioBuffer()).toString();
            return new ExternalCoordinationBody(validateJson(payload, "{}"));
        } catch (IOException ignored) {
            // Parser messages may contain request text and become part of the REST error response.
            throw new RestHandlerException(
                    "Request body must be one UTF-8 JSON value with unique object keys.",
                    HttpResponseStatus.BAD_REQUEST);
        }
    }

    @Override
    protected CompletableFuture<Void> respondToRequest(
            ChannelHandlerContext ctx,
            HttpRequest httpRequest,
            HandlerRequest<ExternalCoordinationBody> request,
            RestfulGateway gateway)
            throws RestHandlerException {
        final JobID jobId = request.getPathParameter(JobIDPathParameter.class);
        final String operatorUid = request.getPathParameter(OperatorUidPathParameter.class);
        if (operatorUid.isBlank()) {
            throw new RestHandlerException(
                    "Operator UID must not be blank.", HttpResponseStatus.BAD_REQUEST);
        }

        final String payload = request.getRequestBody().payload();
        log.debug(
                "Delivering external coordination request to job {}, operator {} ({} characters).",
                jobId,
                operatorUid,
                payload.length());
        try {
            return gateway.deliverCoordinationRequestToCoordinator(
                            jobId,
                            operatorUid,
                            new SerializedValue<>(new ExternalCoordinationRequest(payload)),
                            timeout)
                    .copy()
                    .orTimeout(timeout.toMillis(), TimeUnit.MILLISECONDS)
                    .handle(
                            (response, failure) -> {
                                if (failure != null) {
                                    throw new CompletionException(mapFailure(failure));
                                }
                                return responsePayload(response);
                            })
                    .thenCompose(
                            response ->
                                    HandlerUtils.sendResponse(
                                            ctx,
                                            httpRequest,
                                            response,
                                            HttpResponseStatus.OK,
                                            responseHeaders));
        } catch (IOException e) {
            throw new RestHandlerException(
                    "Could not serialize the external coordination request.",
                    HttpResponseStatus.INTERNAL_SERVER_ERROR,
                    e);
        }
    }

    private static Throwable mapFailure(Throwable failure) {
        final Throwable cause = ExceptionUtils.stripCompletionException(failure);
        if (cause instanceof FlinkJobNotFoundException) {
            return new RestHandlerException(cause.getMessage(), HttpResponseStatus.NOT_FOUND);
        }
        if (cause instanceof IllegalArgumentException) {
            return new RestHandlerException(cause.getMessage(), HttpResponseStatus.BAD_REQUEST);
        }
        return cause;
    }

    private static String responsePayload(CoordinationResponse response) {
        if (!(response instanceof ExternalCoordinationResponse)) {
            throw new CompletionException(
                    new RestHandlerException(
                            "Coordinator did not return an external coordination response.",
                            HttpResponseStatus.INTERNAL_SERVER_ERROR));
        }
        try {
            return validateJson(((ExternalCoordinationResponse) response).getPayload(), "null");
        } catch (IOException ignored) {
            // Parser messages may contain parts of the coordinator's response payload.
            throw new CompletionException(
                    new RestHandlerException(
                            "Coordinator response must be one JSON value with unique object keys.",
                            HttpResponseStatus.INTERNAL_SERVER_ERROR));
        }
    }

    private static String validateJson(String payload, String emptyValue) throws IOException {
        try (JsonParser parser = JSON_FACTORY.createParser(payload)) {
            if (parser.nextToken() == null) {
                return emptyValue;
            }
            parser.skipChildren();
            if (parser.nextToken() != null) {
                throw new IOException("Expected one JSON value.");
            }
            return payload;
        }
    }
}
