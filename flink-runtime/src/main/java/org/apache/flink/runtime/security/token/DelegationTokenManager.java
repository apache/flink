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

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.Configuration;

/**
 * Manager for delegation tokens in a Flink cluster.
 *
 * <p>When delegation tokens are enabled, this manager will make sure long-running apps can run
 * without interruption while accessing secured services. It must contact all the configured secure
 * services to obtain delegation tokens to be distributed to the rest of the application.
 */
@Internal
public interface DelegationTokenManager {
    /**
     * Listener for events in the {@link DelegationTokenManager}.
     *
     * <p>By registering it in the manager one can receive callbacks when events are happening.
     */
    @Internal
    interface Listener {
        /** Callback function when new delegation tokens obtained. */
        void onNewTokensObtained(byte[] tokens) throws Exception;
    }

    /**
     * Obtains new tokens in a one-time fashion and leaves it up to the caller to distribute them.
     */
    void obtainDelegationTokens(DelegationTokenContainer container) throws Exception;

    /**
     * Starts obtaining tokens for the lifetime of the process: obtains tokens inline, propagates
     * them to all local JVM receivers and schedules the next obtain. Fails if the first obtain
     * fails.
     *
     * <p>Tokens are obtained independently of any leadership, so a standby JobManager keeps its
     * local receivers fresh too. Distribution to other processes is attached per leader session
     * with {@link #attachListener(Listener)}.
     */
    void start() throws Exception;

    /**
     * Attaches the listener which distributes tokens to the rest of the cluster (task managers) for
     * the duration of a leader session. The most recently obtained tokens are handed to the
     * listener before this method returns, without contacting the token services. Tokens obtained
     * later are delivered to the listener as well, never older tokens after newer ones.
     */
    void attachListener(Listener listener) throws Exception;

    /**
     * Detaches the listener at the end of a leader session. Has no effect if the listener is not
     * the attached one. A callback to the listener which is in progress is waited for, so none runs
     * after this method returns. Obtaining tokens, and with it the update of the local JVM
     * receivers, continues.
     *
     * <p>The jobs registered with {@link #registerJob(JobID, Configuration)} belong to the leader
     * session, so implementations unregister them here. A job which is still running registers
     * again with the next leader, a job which ended in the meantime never would.
     */
    void detachListener(Listener listener);

    /**
     * Stops obtaining tokens, releases the attached listener, unregisters the jobs which are still
     * registered and closes the providers. This is the end of the manager, it cannot be started
     * again.
     */
    void stop();

    /**
     * Requests an asynchronous obtain which is distributed like every other one, instead of waiting
     * for the next scheduled obtain. May be called from any thread. Has no effect on a manager
     * which is not running. Concurrent requests are coalesced and a configurable cooldown may
     * apply, so a call does not necessarily map to exactly one obtain.
     *
     * <p>Backs {@link
     * org.apache.flink.core.security.token.DelegationTokenManagerCallback#reobtainDelegationTokens()}.
     */
    default void reobtainDelegationTokens() {}

    /**
     * Called when a JobMaster registers with the ResourceManager. Fans the event out to all loaded
     * {@link org.apache.flink.core.security.token.DelegationTokenProvider}s. On failure, the
     * exception is rethrown so the caller can reject the registration attempt. If no successful
     * registration is currently tracked for the job, the manager calls {@link
     * org.apache.flink.core.security.token.DelegationTokenProvider#unregisterJob(JobID)} on all
     * providers to attempt rollback. Otherwise, it keeps the existing registration and does not
     * attempt rollback, because the job's tasks may still be running. A provider can request an
     * asynchronous obtain, subject to the configured cooldown, via {@link
     * org.apache.flink.core.security.token.DelegationTokenManagerCallback#reobtainDelegationTokens()}.
     * Successful registration does not imply that tokens have been obtained or distributed, and
     * does not gate job initialization.
     *
     * <p>A linkage error of a provider is neither handled nor rolled back: the deployment of the
     * provider is broken, so the caller fails the process.
     *
     * @param jobId The ID of the job being registered.
     * @param jobConfiguration The job's configuration.
     */
    default void registerJob(JobID jobId, Configuration jobConfiguration) throws Exception {}

    /**
     * Called when a job is being removed. Attempts to unregister it from all loaded providers. Must
     * be idempotent. Provider failures are caught and logged, so cleanup continues for the other
     * providers.
     *
     * <p>The job is removed from the manager even if cleanup fails. The manager does not retain it
     * for a later cleanup attempt.
     *
     * @param jobId The ID of the job being removed.
     */
    default void unregisterJob(JobID jobId) {}
}
