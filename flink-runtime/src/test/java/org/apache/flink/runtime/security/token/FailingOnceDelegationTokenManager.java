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

package org.apache.flink.runtime.security.token;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A {@link DelegationTokenManager} which does nothing but fail the first {@code registerJob} and
 * remember every registration it was asked for.
 */
public final class FailingOnceDelegationTokenManager extends NoOpDelegationTokenManager {

    private final Exception failure;
    private final List<Tuple2<JobID, Map<String, String>>> registrations =
            new CopyOnWriteArrayList<>();

    public FailingOnceDelegationTokenManager(Exception failure) {
        this.failure = failure;
    }

    /**
     * The job and its configuration of every {@code registerJob} call, the failed one included, in
     * the order of the calls.
     */
    public List<Tuple2<JobID, Map<String, String>>> registrations() {
        return registrations;
    }

    @Override
    public void registerJob(JobID jobId, Configuration jobConfiguration) throws Exception {
        registrations.add(Tuple2.of(jobId, jobConfiguration.toMap()));
        if (registrations.size() == 1) {
            throw failure;
        }
    }
}
