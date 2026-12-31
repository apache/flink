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

package org.apache.flink.runtime.rest.messages.job.metrics;

import org.apache.flink.runtime.rest.messages.ConversionException;
import org.apache.flink.runtime.rest.messages.JobIDPathParameter;
import org.apache.flink.runtime.rest.messages.MessageParameters;
import org.apache.flink.runtime.rest.messages.MessagePathParameter;
import org.apache.flink.runtime.rest.messages.MessageQueryParameter;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Base parameters for batch aggregated subtask metrics. */
public abstract class AggregatedSubtaskMetricsBatchParameters extends MessageParameters {

    private static final Pattern HEX_ID = Pattern.compile("[0-9a-fA-F]{32}");

    private final JobIDPathParameter jobId = new JobIDPathParameter();

    static boolean isValidId(String value) {
        return HEX_ID.matcher(value).matches();
    }

    @Override
    public Collection<MessagePathParameter<?>> getPathParameters() {
        return Collections.singleton(jobId);
    }

    @Override
    public void validateParameters(
            Map<String, String> pathParameters, Map<String, List<String>> queryParameters)
            throws ConversionException {
        if (!isValidId(pathParameters.getOrDefault(JobIDPathParameter.KEY, ""))) {
            throw new ConversionException("Expected a 32-character hexadecimal job ID.");
        }
        final Set<String> allowed =
                getQueryParameters().stream()
                        .map(MessageQueryParameter::getKey)
                        .collect(Collectors.toSet());
        for (String key : queryParameters.keySet()) {
            if (!allowed.contains(key)) {
                throw new ConversionException("Unsupported query parameter: " + key);
            }
        }
        for (MessageQueryParameter<?> parameter : getQueryParameters()) {
            final String key = parameter.getKey();
            final List<String> values = queryParameters.getOrDefault(key, Collections.emptyList());
            if (parameter.isMandatory() && values.isEmpty()) {
                throw new ConversionException("Missing required query parameter: " + key);
            }
            for (String value : values) {
                if (value.isEmpty()
                        || value.startsWith(",")
                        || value.endsWith(",")
                        || value.contains(",,")) {
                    throw new ConversionException("Empty item in query parameter: " + key);
                }
            }
        }
    }
}
