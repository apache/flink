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

package org.apache.flink.core.security.token;

import org.apache.flink.annotation.Experimental;
import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.Configuration;

import java.util.Optional;

/**
 * Delegation token provider API. Instances of {@link DelegationTokenProvider}s are loaded by
 * DelegationTokenManager through service loader. Basically the implementation of this interface is
 * responsible to produce the serialized form of tokens which will be handled by {@link
 * DelegationTokenReceiver} instances both on JobManager and TaskManager side.
 *
 * <p><b>Threading contract.</b> A single instance per provider implementation is created and {@link
 * #init(Configuration, DelegationTokenManagerCallback) initialized} once and then shared for the
 * lifetime of the manager. {@link #obtainDelegationTokens()} usually runs on the manager's IO
 * executor, but the first obtain runs on the thread that starts the manager and one-shot obtains
 * run on the caller's thread, so implementations must not assume a particular thread. {@link
 * #registerJob(JobID, Configuration)} and {@link #unregisterJob(JobID)} are invoked from the
 * ResourceManager main thread; {@code unregisterJob} may additionally be invoked from the thread
 * that stops the manager. These hooks can run concurrently with {@link #obtainDelegationTokens()}.
 * Tokens are obtained for as long as the process runs, also while it is a standby JobManager which
 * has no job registered. A JobManager which becomes the leader first distributes the tokens it
 * obtained last, which can be the ones of the jobs of its previous leader session, so a provider
 * with per-job tokens should report their {@code validUntil}: tokens which expired in the meantime
 * are then not distributed. {@link DelegationTokenManagerCallback#reobtainDelegationTokens()} may
 * be invoked from any thread. Implementations must keep any per-job state thread-safe, and {@code
 * registerJob}/{@code unregisterJob} must be non-blocking so they do not stall the ResourceManager.
 * Defer real work to {@link #obtainDelegationTokens()}.
 */
@Experimental
public interface DelegationTokenProvider {

    /** Config prefix of providers. */
    String CONFIG_PREFIX = "security.delegation.token.provider";

    /** Container for obtained delegation tokens. */
    class ObtainedDelegationTokens {
        /** Serialized form of delegation tokens. */
        private byte[] tokens;

        /**
         * Time until the tokens are valid, if valid forever then `Optional.empty()` should be
         * returned.
         */
        private Optional<Long> validUntil;

        public ObtainedDelegationTokens(byte[] tokens, Optional<Long> validUntil) {
            this.tokens = tokens;
            this.validUntil = validUntil;
        }

        public byte[] getTokens() {
            return tokens;
        }

        public Optional<Long> getValidUntil() {
            return validUntil;
        }
    }

    /** Name of the service to provide delegation tokens. This name should be unique. */
    String serviceName();

    /** Config prefix of the service. */
    default String serviceConfigPrefix() {
        return String.format("%s.%s", CONFIG_PREFIX, serviceName());
    }

    /**
     * Called by DelegationTokenManager to initialize provider after construction.
     *
     * @param configuration Configuration to initialize the provider.
     */
    void init(Configuration configuration) throws Exception;

    /**
     * Called by DelegationTokenManager to initialize the provider after construction, additionally
     * handing it a {@link DelegationTokenManagerCallback} it can use to request a token re-obtain.
     *
     * <p>This is the entry point the manager actually calls. The default implementation ignores the
     * callback and delegates to {@link #init(Configuration)}, so providers that do not need to
     * trigger re-obtains keep implementing only {@link #init(Configuration)}. A provider that wants
     * to request re-obtains overrides this method, retains the callback, and invokes {@link
     * DelegationTokenManagerCallback#reobtainDelegationTokens()} when needed.
     *
     * @param configuration Configuration to initialize the provider.
     * @param callback Used to ask the manager to re-obtain tokens. May be retained and called
     *     later.
     */
    default void init(Configuration configuration, DelegationTokenManagerCallback callback)
            throws Exception {
        init(configuration);
    }

    /**
     * Return whether delegation tokens are required for this service.
     *
     * @return true if delegation tokens are required.
     */
    boolean delegationTokensRequired() throws Exception;

    /**
     * Obtain delegation tokens for this service.
     *
     * @return the obtained delegation tokens.
     */
    ObtainedDelegationTokens obtainDelegationTokens() throws Exception;

    /**
     * Called with the job's configuration when its JobMaster registers with the ResourceManager.
     * Re-registration may occur while the job's tasks are running.
     *
     * <p>This notification does not gate job initialization: operator coordinators may already have
     * started. Successful registration does not imply that tokens have been obtained or
     * distributed.
     *
     * <p>To get the job's tokens distributed without waiting for the periodic renewal, call {@link
     * DelegationTokenManagerCallback#reobtainDelegationTokens()} on the callback handed to {@link
     * #init(Configuration, DelegationTokenManagerCallback)} to request an asynchronous obtain
     * cycle, subject to the configured cooldown. If no provider reports a {@code validUntil} for
     * its tokens, there is no periodic renewal at all and the request is the only thing which gets
     * the job's tokens obtained.
     *
     * <p>A provider that requests a re-obtain must record this job's per-job state <em>before</em>
     * invoking {@link DelegationTokenManagerCallback#reobtainDelegationTokens()}. That call merely
     * schedules (or coalesces into) an obtain cycle that runs later on another thread. Recording
     * first establishes the happens-before that lets the serving cycle observe this job's state.
     * Recording afterwards races with the cycle and the job's tokens may be skipped until the next
     * obtain.
     *
     * <p>Must be idempotent: it may be called more than once for the same {@code jobId} (e.g. when
     * the JobMaster reconnects to the ResourceManager, or when a new JobMaster takes over the job).
     *
     * <p>Should not throw: an unchecked exception rejects the current registration attempt. If the
     * manager does not currently track a successful registration for this job, it calls {@link
     * #unregisterJob(JobID)} on all providers to attempt rollback. Otherwise, it keeps the existing
     * registration and does not invoke {@code unregisterJob} for that failure, because the job's
     * tasks may still be running. Keeping the registration does not undo changes providers made
     * during the failed attempt. The JobMaster retries the registration, so a provider which keeps
     * throwing keeps the job from getting resources.
     *
     * <p>A linkage error fails the JobManager process, and with it all jobs of a session cluster:
     * it means that the deployment of the provider is broken, which no retry of the registration
     * fixes.
     *
     * <p>Prefer deferring token retrieval to the retrying {@link #obtainDelegationTokens()} cycle
     * so transient fetch failures do not prevent registration. Note that an exception from {@code
     * obtainDelegationTokens()} fails the whole obtain: no tokens of any provider are distributed
     * until a retry succeeds.
     *
     * @param jobId The job id of the job.
     * @param jobConfiguration A copy of the configuration which the job was submitted with. The
     *     copy is shallow: setting an option on it does not affect the job, but a value which it
     *     returns, like a list, must not be modified in place.
     */
    default void registerJob(JobID jobId, Configuration jobConfiguration) {}

    /**
     * Called to release per-job state when a job is removed, a registration attempt is rolled back,
     * the leader session of the ResourceManager ends, or the manager stops. A job is removed when
     * its JobMaster disconnects from the ResourceManager with a globally terminal job status, or
     * when the job has had no leading JobMaster for {@code resourcemanager.job.timeout}. That is
     * best effort: the ResourceManager can miss the end of a job, e.g. without high availability
     * when the JobMaster has no connection to the ResourceManager at that moment, and the job is
     * then only unregistered when the leader session ends.
     *
     * <p>Must be idempotent and should not throw. It may be called for a job which this provider
     * never saw in {@code registerJob}.
     *
     * <p>Exceptions and linkage errors are caught and logged, so cleanup continues for the other
     * providers. The manager removes the job from its tracking even if cleanup fails and does not
     * retain it for a later cleanup attempt. Providers are responsible for releasing any remaining
     * state in {@link #close()}.
     *
     * @param jobId The job id of the job.
     */
    default void unregisterJob(JobID jobId) {}

    /**
     * Closes the provider. Any resources should be released.
     *
     * <p>Called at most once, when the manager stops: at process shutdown, when the first obtain
     * fails and with it the start of the process, or after a one-time obtain on the client. It is
     * not called if the manager could not be created, e.g. because the {@code init} of another
     * provider failed. It is not called on ResourceManager leadership changes: the provider
     * instance stays in use and keeps obtaining tokens.
     *
     * <p>The manager does not wait for an obtain which is in progress, so {@link
     * #obtainDelegationTokens()} may be running during {@code close()} and may still be called
     * shortly after it. Implementations must release resources in a way that is safe with respect
     * to that.
     */
    default void close() {}
}
