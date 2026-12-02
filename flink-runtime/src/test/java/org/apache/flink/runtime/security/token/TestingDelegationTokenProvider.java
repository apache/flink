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
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.security.token.DelegationTokenManagerCallback;
import org.apache.flink.core.security.token.DelegationTokenProvider;

import javax.annotation.Nullable;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

import static org.apache.flink.util.Preconditions.checkArgument;

/**
 * A {@link DelegationTokenProvider} for tests which need several providers with their own behavior.
 * The tokens it hands out are the bytes of {@code "tokens of <service name>"}, so a test can see
 * which provider they came from.
 *
 * <p>It is an instance and not a service-loaded class, so a test injects it through a {@code
 * TestingPluginManager} and sees every call.
 */
public final class TestingDelegationTokenProvider implements DelegationTokenProvider {

    private final String serviceName;
    private final Optional<Long> validUntil;
    private final AtomicInteger obtainCalls = new AtomicInteger();
    private final Map<JobID, Configuration> registeredJobs = new ConcurrentHashMap<>();
    private final List<JobID> unregisteredJobs = new CopyOnWriteArrayList<>();
    private final List<String> lifecycleCalls = new CopyOnWriteArrayList<>();
    private boolean tokensRequired = true;
    private boolean returnNoTokens;
    @Nullable private Throwable initFailure;
    @Nullable private volatile Throwable registerFailure;
    @Nullable private volatile Throwable unregisterFailure;
    @Nullable private volatile Throwable closeFailure;
    @Nullable private volatile DelegationTokenManagerCallback callback;
    private volatile BiConsumer<JobID, Configuration> onRegisterJob = (jobId, configuration) -> {};

    private TestingDelegationTokenProvider(String serviceName, Optional<Long> validUntil) {
        this.serviceName = serviceName;
        this.validUntil = validUntil;
    }

    /** A provider whose tokens are valid until the given time. */
    public static TestingDelegationTokenProvider validUntil(String serviceName, long validUntil) {
        return new TestingDelegationTokenProvider(serviceName, Optional.of(validUntil));
    }

    /** A provider which does not know when its tokens expire. */
    public static TestingDelegationTokenProvider withoutExpiry(String serviceName) {
        return new TestingDelegationTokenProvider(serviceName, Optional.empty());
    }

    /** The provider says that the service needs no tokens. */
    public TestingDelegationTokenProvider notRequiringTokens() {
        tokensRequired = false;
        return this;
    }

    /** Obtaining returns {@code null} instead of tokens, which a provider must never do. */
    public TestingDelegationTokenProvider returningNoTokens() {
        returnNoTokens = true;
        return this;
    }

    /** The init of the provider fails with the given exception or error. */
    public TestingDelegationTokenProvider failingInitWith(Throwable failure) {
        initFailure = failure;
        return this;
    }

    /**
     * Registering a job fails with the given unchecked exception or error, after the provider
     * stored the job. {@code null} lets it succeed again.
     */
    public TestingDelegationTokenProvider failingRegisterWith(@Nullable Throwable failure) {
        registerFailure = unchecked(failure);
        return this;
    }

    /**
     * Unregistering a job fails with the given unchecked exception or error, and the provider keeps
     * the job. {@code null} lets it succeed again.
     */
    public TestingDelegationTokenProvider failingUnregisterWith(@Nullable Throwable failure) {
        unregisterFailure = unchecked(failure);
        return this;
    }

    /** Closing the provider fails with the given unchecked exception or error. */
    public TestingDelegationTokenProvider failingCloseWith(@Nullable Throwable failure) {
        closeFailure = unchecked(failure);
        return this;
    }

    /** The action runs in every {@code registerJob}, with the configuration the provider got. */
    public TestingDelegationTokenProvider onRegisterJob(BiConsumer<JobID, Configuration> action) {
        onRegisterJob = action;
        return this;
    }

    /** The callback this provider got when it was initialized. */
    @Nullable
    public DelegationTokenManagerCallback callback() {
        return callback;
    }

    /** The jobs this provider holds: registered and not unregistered successfully. */
    public Set<JobID> registeredJobs() {
        return registeredJobs.keySet();
    }

    /** The configuration this provider got for a job it holds, {@code null} for any other job. */
    @Nullable
    public Configuration registeredJobConfiguration(JobID jobId) {
        return registeredJobs.get(jobId);
    }

    /** The jobs this provider was asked to unregister, also if it failed to. */
    public List<JobID> unregisteredJobs() {
        return unregisteredJobs;
    }

    /**
     * The {@code registerJob}, {@code unregisterJob} and {@code close} calls this provider got, by
     * the name of the method and in their order.
     */
    public List<String> lifecycleCalls() {
        return lifecycleCalls;
    }

    /** The tokens this provider hands out. */
    public byte[] tokens() {
        return ("tokens of " + serviceName).getBytes(StandardCharsets.UTF_8);
    }

    /** The number of times the tokens of this provider were obtained. */
    public int obtainCalls() {
        return obtainCalls.get();
    }

    @Override
    public String serviceName() {
        return serviceName;
    }

    @Override
    public void init(Configuration configuration) throws Exception {
        if (initFailure instanceof Error) {
            throw (Error) initFailure;
        } else if (initFailure instanceof Exception) {
            throw (Exception) initFailure;
        }
    }

    @Override
    public void init(Configuration configuration, DelegationTokenManagerCallback callback)
            throws Exception {
        this.callback = callback;
        init(configuration);
    }

    @Override
    public boolean delegationTokensRequired() {
        return tokensRequired;
    }

    @Override
    public ObtainedDelegationTokens obtainDelegationTokens() {
        obtainCalls.incrementAndGet();
        return returnNoTokens ? null : new ObtainedDelegationTokens(tokens(), validUntil);
    }

    @Override
    public void registerJob(JobID jobId, Configuration jobConfiguration) {
        lifecycleCalls.add("registerJob");
        registeredJobs.put(jobId, jobConfiguration);
        onRegisterJob.accept(jobId, jobConfiguration);
        throwIfSet(registerFailure);
    }

    @Override
    public void unregisterJob(JobID jobId) {
        lifecycleCalls.add("unregisterJob");
        unregisteredJobs.add(jobId);
        throwIfSet(unregisterFailure);
        registeredJobs.remove(jobId);
    }

    @Override
    public void close() {
        lifecycleCalls.add("close");
        throwIfSet(closeFailure);
    }

    @Nullable
    private static Throwable unchecked(@Nullable Throwable failure) {
        checkArgument(
                failure == null || failure instanceof RuntimeException || failure instanceof Error,
                "The method can only throw an unchecked exception or an error");
        return failure;
    }

    private static void throwIfSet(@Nullable Throwable failure) {
        if (failure instanceof Error) {
            throw (Error) failure;
        } else if (failure instanceof RuntimeException) {
            throw (RuntimeException) failure;
        }
    }
}
