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
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.plugin.PluginManager;
import org.apache.flink.core.security.token.DelegationTokenProvider;
import org.apache.flink.core.security.token.DelegationTokenReceiver;
import org.apache.flink.util.InstantiationUtil;
import org.apache.flink.util.TimeUtils;
import org.apache.flink.util.clock.SystemClock;
import org.apache.flink.util.concurrent.FutureUtils;
import org.apache.flink.util.concurrent.ScheduledExecutor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

import static org.apache.flink.configuration.SecurityOptions.DELEGATION_TOKENS_RENEWAL_RETRY_INITIAL_BACKOFF;
import static org.apache.flink.configuration.SecurityOptions.DELEGATION_TOKENS_RENEWAL_RETRY_MAX_BACKOFF;
import static org.apache.flink.configuration.SecurityOptions.DELEGATION_TOKENS_RENEWAL_TIME_RATIO;
import static org.apache.flink.configuration.SecurityOptions.DELEGATION_TOKENS_REOBTAIN_COOLDOWN;
import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/**
 * Manager for delegation tokens in a Flink cluster.
 *
 * <p>When delegation tokens are enabled, this manager will make sure long-running apps can run
 * without interruption while accessing secured services. It periodically contacts all the
 * configured secure services to obtain delegation tokens, updates the receivers of the local JVM
 * and hands the tokens to the attached listener to be distributed to the rest of the application.
 *
 * <p>Tokens are obtained for the lifetime of the process ({@link #start()} to {@link #stop()}) and
 * not for its leadership, so a standby JobManager keeps its local receivers fresh and does not take
 * over with aged tokens. A listener is attached for the duration of a leader session only, and the
 * jobs registered with {@link #registerJob(JobID, Configuration)} are tracked for that duration
 * only.
 *
 * <p>A provider can ask for an obtain outside of the schedule, see {@link
 * #reobtainDelegationTokens()}. Such requests are coalesced, spaced by a cooldown and never delay
 * an obtain which is already scheduled.
 *
 * <p>The manager never renews a token, even where the service supports it. It obtains new tokens
 * before the old ones expire, so it works the same way for every service.
 */
@Internal
public class DefaultDelegationTokenManager implements DelegationTokenManager {

    private static final String PROVIDER_RECEIVER_INCONSISTENCY_ERROR =
            "There is an inconsistency between loaded delegation token providers and receivers. "
                    + "One must implement a DelegationTokenProvider and a DelegationTokenReceiver "
                    + "with the same service name and add them together to the classpath to make "
                    + "the system consistent. The mentioned classes are loaded with Java's service "
                    + "loader so the appropriate META-INF registration also needs to be created.";

    private static final Logger LOG = LoggerFactory.getLogger(DefaultDelegationTokenManager.class);

    private static final long NO_PREVIOUS_REOBTAIN = Long.MIN_VALUE;

    private static final long MIN_SUBMISSION_RETRY_DELAY_MILLIS = 1_000L;

    private static final long SUBMISSION_REJECTION_WARN_INTERVAL_MILLIS = 60_000L;

    /** Wall-clock time: the expiry of a token is a point in it. */
    private final Clock clock;

    /**
     * Monotonic time in milliseconds for the cooldown and the deadline of the pending obtain, which
     * an adjustment of the wall clock must not distort. Never mixed with {@link #clock} in one
     * expression.
     */
    private final LongSupplier monotonicClockMillis;

    private final double tokensRenewalTimeRatio;

    private final long renewalRetryInitialBackoff;

    private final long renewalRetryMaxBackoff;

    private final long reobtainCooldownMillis;

    /**
     * Serializes the obtains. An obtain on request can be due while a scheduled one is still
     * running on the multi-threaded IO executor, and two concurrent obtains could hand out their
     * tokens in the wrong order.
     */
    private final Object obtainCycleLock = new Object();

    /**
     * The backoff of the next retry of a failed obtain. It doubles with every retry up to the
     * maximum and is reset by a successful obtain.
     */
    @GuardedBy("obtainCycleLock")
    @VisibleForTesting
    long currentRetryBackoff;

    /** The earliest expiry of the tokens of the last successful obtain. */
    @GuardedBy("obtainCycleLock")
    @VisibleForTesting
    long lastKnownExpiry = Long.MAX_VALUE;

    private final DelegationTokenProviderRepository delegationTokenProviderRepository;

    private final DelegationTokenReceiverRepository delegationTokenReceiverRepository;

    @Nullable private final ScheduledExecutor scheduledExecutor;

    @Nullable private final ExecutorService ioExecutor;

    private final Object stateLock = new Object();

    @GuardedBy("stateLock")
    private State state = State.CREATED;

    /** The timer of the pending obtain, or the retry of a submission which was rejected. */
    @GuardedBy("stateLock")
    @Nullable
    private Future<?> scheduledObtain;

    /** Whether the pending obtain still has to be handed to the IO executor. */
    @GuardedBy("stateLock")
    private boolean obtainDispatchPending;

    /** Fences the timer and the rejection handling of an obtain which was replaced or cancelled. */
    @GuardedBy("stateLock")
    private long obtainTaskGeneration;

    @GuardedBy("stateLock")
    private long consecutiveSubmissionRejections;

    @GuardedBy("stateLock")
    private long lastSubmissionRejectionWarnAtMillis;

    /**
     * The monotonic time at which {@link #scheduledObtain} fires, {@link Long#MAX_VALUE} if none
     * was scheduled or the pending one was cancelled. It is in the past once the timer fired. An
     * obtain on request only ever brings the pending obtain forward. Pushing it back could let a
     * short-lived token expire before new ones are obtained.
     */
    @GuardedBy("stateLock")
    private long nextScheduledAtMillis = Long.MAX_VALUE;

    /**
     * Counts the obtains which began. A timer remembers the value from the time it is created, so
     * its obtain can tell whether another obtain began since then.
     */
    @GuardedBy("stateLock")
    private long startedObtains;

    /**
     * Whether an obtain on request is pending. Further requests are coalesced into it until an
     * obtain begins.
     */
    @GuardedBy("stateLock")
    private boolean reobtainScheduled;

    /**
     * The monotonic time at which the last obtain which served a request began, or {@link
     * #NO_PREVIOUS_REOBTAIN}. The cooldown is measured from it. A scheduled obtain which serves no
     * request does not move it, the start of a leader session resets it.
     */
    @GuardedBy("stateLock")
    private long lastReobtainAtMillis = NO_PREVIOUS_REOBTAIN;

    @GuardedBy("stateLock")
    @Nullable
    private Listener listener;

    /** The newest tokens in the form the listener receives them. */
    @GuardedBy("stateLock")
    @Nullable
    private byte[] latestTokens;

    /** The expiry of {@link #latestTokens}, {@link Long#MAX_VALUE} if the providers report none. */
    @GuardedBy("stateLock")
    private long latestTokensExpiry = Long.MAX_VALUE;

    /**
     * Serializes the listener callbacks so that a listener never sees older tokens after newer
     * ones, and lets {@link #detachListener(Listener)} wait for the one in progress. Never acquired
     * while holding {@link #stateLock}.
     */
    private final Object deliveryLock = new Object();

    /**
     * The jobs which all providers accepted. A job leaves the set when it is unregistered, even if
     * a provider fails to release its state.
     *
     * <p>The set keeps a failed re-registration from rolling back the registration the job already
     * has, and tells which jobs to unregister when the leader session or the manager ends. It is
     * read and updated on the main thread of the ResourceManager, whose leader sessions do not
     * overlap, and by {@link #stop()}.
     */
    private final Set<JobID> registeredJobs = ConcurrentHashMap.newKeySet();

    public DefaultDelegationTokenManager(
            Configuration configuration,
            @Nullable PluginManager pluginManager,
            @Nullable ScheduledExecutor scheduledExecutor,
            @Nullable ExecutorService ioExecutor) {
        this(
                configuration,
                pluginManager,
                scheduledExecutor,
                ioExecutor,
                Clock.systemDefaultZone());
    }

    @VisibleForTesting
    DefaultDelegationTokenManager(
            Configuration configuration,
            @Nullable PluginManager pluginManager,
            @Nullable ScheduledExecutor scheduledExecutor,
            @Nullable ExecutorService ioExecutor,
            Clock clock) {
        this(
                configuration,
                pluginManager,
                scheduledExecutor,
                ioExecutor,
                clock,
                SystemClock.getInstance()::relativeTimeMillis);
    }

    @VisibleForTesting
    DefaultDelegationTokenManager(
            Configuration configuration,
            @Nullable PluginManager pluginManager,
            @Nullable ScheduledExecutor scheduledExecutor,
            @Nullable ExecutorService ioExecutor,
            Clock clock,
            LongSupplier monotonicClockMillis) {
        checkNotNull(configuration, "Flink configuration must not be null");
        this.tokensRenewalTimeRatio = configuration.get(DELEGATION_TOKENS_RENEWAL_TIME_RATIO);
        this.renewalRetryInitialBackoff =
                configuration.get(DELEGATION_TOKENS_RENEWAL_RETRY_INITIAL_BACKOFF).toMillis();
        this.renewalRetryMaxBackoff =
                configuration.get(DELEGATION_TOKENS_RENEWAL_RETRY_MAX_BACKOFF).toMillis();
        this.currentRetryBackoff = renewalRetryInitialBackoff;
        this.reobtainCooldownMillis =
                configuration.get(DELEGATION_TOKENS_REOBTAIN_COOLDOWN).toMillis();
        this.scheduledExecutor = scheduledExecutor;
        this.ioExecutor = ioExecutor;
        this.clock = checkNotNull(clock, "Clock must not be null");
        this.monotonicClockMillis =
                checkNotNull(monotonicClockMillis, "Monotonic clock must not be null");
        // The providers get the callback in their init, so everything a request reads is set.
        this.delegationTokenProviderRepository =
                new DelegationTokenProviderRepository(
                        configuration, pluginManager, this::reobtainDelegationTokens);
        this.delegationTokenReceiverRepository =
                new DelegationTokenReceiverRepository(configuration, pluginManager);
        checkProviderAndReceiverConsistency(
                delegationTokenProviderRepository.delegationTokenProviders,
                delegationTokenReceiverRepository.delegationTokenReceivers);
    }

    @VisibleForTesting
    static void checkProviderAndReceiverConsistency(
            Map<String, DelegationTokenProvider> providers,
            Map<String, DelegationTokenReceiver> receivers) {
        LOG.info("Checking provider and receiver instances consistency");
        if (providers.size() != receivers.size()) {
            Set<String> missingReceiverServiceNames = new HashSet<>(providers.keySet());
            missingReceiverServiceNames.removeAll(receivers.keySet());
            if (!missingReceiverServiceNames.isEmpty()) {
                throw new IllegalStateException(
                        PROVIDER_RECEIVER_INCONSISTENCY_ERROR
                                + " Missing receivers: "
                                + String.join(",", missingReceiverServiceNames));
            }

            Set<String> missingProviderServiceNames = new HashSet<>(receivers.keySet());
            missingProviderServiceNames.removeAll(providers.keySet());
            if (!missingProviderServiceNames.isEmpty()) {
                throw new IllegalStateException(
                        PROVIDER_RECEIVER_INCONSISTENCY_ERROR
                                + " Missing providers: "
                                + String.join(",", missingProviderServiceNames));
            }
        }
        LOG.info("Provider and receiver instances are consistent");
    }

    /**
     * Obtains new tokens in a one-time fashion and leaves it up to the caller to distribute them.
     */
    @Override
    public void obtainDelegationTokens(DelegationTokenContainer container) throws Exception {
        LOG.info("Obtaining delegation tokens");
        obtainDelegationTokensAndGetExpiry(container);
        LOG.info("Delegation tokens obtained successfully");
    }

    /**
     * Obtains the tokens of the providers which require them, adds them to the container and
     * returns their expiry: the earliest {@code validUntil} of the obtained tokens, empty if no
     * provider reports one.
     */
    protected Optional<Long> obtainDelegationTokensAndGetExpiry(
            DelegationTokenContainer container) {
        return delegationTokenProviderRepository.obtainDelegationTokensAndGetExpiry(container);
    }

    /**
     * Starts obtaining tokens for the lifetime of the process: obtains tokens inline, propagates
     * them to the local JVM receivers and schedules the next obtain. A failure of the first obtain
     * is not retried but thrown, because the process may need the tokens right away (e.g.
     * BlobServer).
     */
    @Override
    public void start() throws Exception {
        checkNotNull(scheduledExecutor, "Scheduled executor must not be null");
        checkNotNull(ioExecutor, "IO executor must not be null");
        synchronized (stateLock) {
            checkState(
                    state == State.CREATED,
                    "The delegation token manager can only be started once, current state: %s",
                    state);
            state = State.RUNNING;
        }

        try {
            obtainDistributeAndScheduleNext();
        } catch (Throwable t) {
            stop();
            throw t;
        }
    }

    @Override
    public void attachListener(Listener listener) throws Exception {
        checkNotNull(listener, "Listener must not be null");
        synchronized (stateLock) {
            checkState(
                    state == State.RUNNING,
                    "The delegation token manager must be running to attach a listener, current state: %s",
                    state);
            if (this.listener != null && this.listener != listener) {
                LOG.warn("Replacing the attached delegation token listener");
            }
            this.listener = listener;
            // The jobs of this leader session register next. Their first request must not wait
            // for the cooldown of an obtain which ran before the session. A request which is
            // pending already keeps its time.
            lastReobtainAtMillis = NO_PREVIOUS_REOBTAIN;
            LOG.info("Delegation token listener attached");
        }
        deliverLatestTokens();
    }

    @Override
    public void detachListener(Listener listener) {
        checkNotNull(listener, "Listener must not be null");
        final boolean detached;
        // Waits for the delivery in progress, so that no callback runs once this method returns.
        synchronized (deliveryLock) {
            synchronized (stateLock) {
                detached = this.listener == listener;
                if (detached) {
                    this.listener = null;
                    LOG.info("Delegation token listener detached");
                }
            }
        }
        if (detached) {
            // The leader session ends here. A job which is still running registers again with
            // the next leader, a job which ended in the meantime never would and its state
            // would stay in the providers.
            unregisterAllJobs();
        }
    }

    /**
     * One obtain: gets new tokens from the providers, updates the local JVM receivers, stores the
     * tokens as the latest ones, delivers them to the attached listener and schedules the next
     * obtain. Does nothing if the manager is not running.
     */
    private void obtainDistributeAndScheduleNext() throws Exception {
        synchronized (obtainCycleLock) {
            synchronized (stateLock) {
                if (state != State.RUNNING) {
                    LOG.info("Delegation token obtain skipped, the manager is not running");
                    return;
                }
                startedObtains++;
                // A timer which is still pending was created before this obtain began, so its
                // obtain would be skipped. It is retired here: a request which arrives from now on
                // must not take its deadline for the one of an obtain which is still to come.
                cancelScheduledObtain();
                if (reobtainScheduled) {
                    lastReobtainAtMillis = monotonicClockMillis.getAsLong();
                }
                // The requests stay coalesced up to here, so they cannot fill the IO executor
                // with obtains which wait for the one in progress.
                reobtainScheduled = false;
                consecutiveSubmissionRejections = 0;
                lastSubmissionRejectionWarnAtMillis = 0;
            }

            LOG.info("Obtaining and distributing delegation tokens");
            DelegationTokenContainer container = new DelegationTokenContainer();
            Optional<Long> expiry = obtainDelegationTokensAndGetExpiry(container);

            if (container.hasTokens()) {
                delegationTokenReceiverRepository.onNewTokensObtained(container);
                storeAndDeliverLatestTokens(
                        InstantiationUtil.serializeObject(container),
                        expiry.orElse(Long.MAX_VALUE));
            } else {
                LOG.warn(
                        "No tokens obtained so skipping the update of the receivers and the delivery");
            }

            // Also an obtain without an expiry is a successful one: an obtain on request can
            // follow it and must not start with the backoff of failures before it.
            currentRetryBackoff = renewalRetryInitialBackoff;
            if (expiry.isPresent()) {
                lastKnownExpiry = expiry.get();
                long obtainDelay = calculateObtainDelay(clock, expiry.get());
                long effectiveDelay = scheduleNextObtainIfRunning(obtainDelay);
                if (effectiveDelay >= 0) {
                    LOG.info(
                            "Next delegation token obtain scheduled with {} delay",
                            TimeUtils.formatWithHighestUnit(Duration.ofMillis(effectiveDelay)));
                }
            } else {
                LOG.warn(
                        "Next delegation token obtain not scheduled because either no tokens were obtained or none of the tokens specified its expiry");
            }
        }
    }

    private void storeAndDeliverLatestTokens(byte[] serializedTokens, long expiry)
            throws Exception {
        synchronized (stateLock) {
            latestTokens = serializedTokens;
            latestTokensExpiry = expiry;
        }
        deliverLatestTokens();
    }

    /**
     * Hands the newest tokens to the attached listener, unless they expired: a listener which
     * distributes them would replace tokens which are still valid with ones which are not. Every
     * delivery reads them while it holds the delivery lock, so a delivery which was waiting for
     * another one does not hand over tokens which are older than the ones the other one handed
     * over.
     */
    private void deliverLatestTokens() throws Exception {
        synchronized (deliveryLock) {
            final Listener currentListener;
            final byte[] tokens;
            final long tokensExpiry;
            synchronized (stateLock) {
                currentListener = listener;
                tokens = latestTokens;
                tokensExpiry = latestTokensExpiry;
            }
            if (currentListener == null || tokens == null) {
                return;
            }
            if (clock.millis() >= tokensExpiry) {
                LOG.warn(
                        "The latest delegation tokens expired at {}, they are not delivered to the listener",
                        Instant.ofEpochMilli(tokensExpiry));
                return;
            }
            LOG.info("Delivering the latest tokens to the listener");
            currentListener.onNewTokensObtained(tokens);
            LOG.info("Latest tokens delivered to the listener successfully");
        }
    }

    /**
     * Schedules the obtain which follows a successful one, or the retry of a failed one. An obtain
     * on request which is pending is brought forward if the given delay is shorter and is left in
     * place otherwise, so a pending obtain is never delayed.
     *
     * @return the delay of the obtain which runs next, or -1 if none is scheduled because the
     *     manager is not running or the IO executor is shut down
     */
    @VisibleForTesting
    long scheduleNextObtainIfRunning(long delayMillis) {
        // Tokens which are past their expiry are due now. The clamp also keeps a negative delay
        // apart from the -1 of nothing scheduled.
        delayMillis = Math.max(0L, delayMillis);
        synchronized (stateLock) {
            if (state != State.RUNNING) {
                LOG.info(
                        "Next delegation token obtain is not scheduled, the manager is not running");
                return -1L;
            }
            if (reobtainScheduled) {
                long pendingInMillis =
                        Math.max(0L, nextScheduledAtMillis - monotonicClockMillis.getAsLong());
                if (delayMillis < pendingInMillis) {
                    // The request stays pending, so further ones are coalesced until the
                    // obtain starts.
                    return scheduleObtainLocked(delayMillis);
                }
                LOG.debug(
                        "An obtain on request is already pending with no greater delay, leaving it in place");
                return pendingInMillis;
            }
            return scheduleObtainLocked(delayMillis);
        }
    }

    /**
     * Schedules an obtain after the given delay and replaces the pending one. Only called after
     * {@link #start()}, so the executors are not null.
     *
     * @return the effective delay, which is the one of the retry if the submission was rejected, or
     *     -1 if the IO executor is shut down
     */
    @GuardedBy("stateLock")
    private long scheduleObtainLocked(long delayMillis) {
        cancelScheduledObtain();
        final long generation = obtainTaskGeneration;
        final long startedObtainsAtScheduling = startedObtains;
        nextScheduledAtMillis = monotonicClockMillis.getAsLong() + delayMillis;
        obtainDispatchPending = true;
        try {
            try {
                scheduledObtain =
                        scheduledExecutor.schedule(
                                () -> dispatchObtain(generation, startedObtainsAtScheduling),
                                delayMillis,
                                TimeUnit.MILLISECONDS);
                return delayMillis;
            } catch (RejectedExecutionException e) {
                // The scheduler does not tell whether it is shut down. If the IO executor is, a
                // retry is pointless because no obtain can run anymore.
                if (ioExecutor.isShutdown()) {
                    reobtainScheduled = false;
                    nextScheduledAtMillis = Long.MAX_VALUE;
                    obtainDispatchPending = false;
                    LOG.debug(
                            "Delegation token obtain rejected by the scheduled executor during the shutdown of the IO executor",
                            e);
                    return -1L;
                }
                // The scheduler may be saturated instead of shut down. The submission is retried
                // with a timer of its own, which does not depend on the scheduler which rejected
                // it. The obtain itself still runs on the IO executor.
                final long retryDelay =
                        Math.max(
                                delayMillis,
                                Math.max(
                                        MIN_SUBMISSION_RETRY_DELAY_MILLIS,
                                        renewalRetryInitialBackoff));
                final CompletableFuture<Void> retryFuture = new CompletableFuture<>();
                scheduledObtain = retryFuture;
                nextScheduledAtMillis = monotonicClockMillis.getAsLong() + retryDelay;
                retryFuture.thenRun(
                        () -> {
                            synchronized (stateLock) {
                                if (state != State.RUNNING
                                        || generation != obtainTaskGeneration
                                        || scheduledObtain != retryFuture) {
                                    return;
                                }
                                scheduleObtainLocked(0L);
                            }
                        });
                completeSchedulingRetry(retryFuture, retryDelay);
                logSubmissionRejection("scheduled executor", retryDelay, e);
                return retryDelay;
            }
        } catch (Throwable t) {
            // Without a pending obtain later requests must not be coalesced into one.
            cancelScheduledObtain();
            reobtainScheduled = false;
            // The submission may run in the continuation of a future, which would hide the failure.
            LOG.error("Failed to schedule the delegation token obtain", t);
            throw t;
        }
    }

    private void dispatchObtain(long generation, long startedObtainsAtScheduling) {
        synchronized (stateLock) {
            if (state != State.RUNNING || generation != obtainTaskGeneration) {
                return;
            }
        }
        try {
            ioExecutor.execute(
                    () -> {
                        // The obtain can start before execute() returns. A request which arrives
                        // during it must not take its timer for one which is due but not handed
                        // over yet.
                        markObtainDispatched(generation);
                        runDispatchedObtain(startedObtainsAtScheduling);
                    });
            markObtainDispatched(generation);
        } catch (RejectedExecutionException e) {
            synchronized (stateLock) {
                if (state != State.RUNNING || generation != obtainTaskGeneration) {
                    return;
                }
                if (ioExecutor.isShutdown()) {
                    cancelScheduledObtain();
                    reobtainScheduled = false;
                    LOG.debug(
                            "Delegation token obtain rejected during the shutdown of the IO executor",
                            e);
                    return;
                }
                final long retryDelay =
                        scheduleObtainLocked(
                                Math.max(
                                        MIN_SUBMISSION_RETRY_DELAY_MILLIS,
                                        renewalRetryInitialBackoff));
                if (retryDelay >= 0) {
                    logSubmissionRejection("IO executor", retryDelay, e);
                } else {
                    LOG.debug(
                            "Retry of the delegation token obtain rejected during the shutdown of the IO executor",
                            e);
                }
            }
        }
    }

    /**
     * Runs the obtain of a timer, unless another obtain began after the timer was created. That one
     * served the requests which were coalesced into this one, and it gets tokens which are newer
     * than the ones this obtain was due for or, if it failed, schedules its own retry. Running this
     * one as well would serve a request which arrived after that, before its cooldown has passed.
     */
    private void runDispatchedObtain(long startedObtainsAtScheduling) {
        synchronized (obtainCycleLock) {
            synchronized (stateLock) {
                if (startedObtains != startedObtainsAtScheduling) {
                    LOG.debug(
                            "Delegation token obtain skipped, another one began after it was scheduled");
                    return;
                }
            }
            runScheduledObtainAndRetryOnFailure();
        }
    }

    private void markObtainDispatched(long generation) {
        synchronized (stateLock) {
            if (state == State.RUNNING && generation == obtainTaskGeneration) {
                obtainDispatchPending = false;
            }
        }
    }

    /**
     * Logs the first rejection with its stack trace, and the following ones as a count at most once
     * per interval, until an obtain starts.
     */
    @GuardedBy("stateLock")
    private void logSubmissionRejection(
            String executor, long retryDelay, RejectedExecutionException rejection) {
        consecutiveSubmissionRejections++;
        final long now = monotonicClockMillis.getAsLong();
        final String formattedDelay =
                TimeUtils.formatWithHighestUnit(Duration.ofMillis(retryDelay));
        if (consecutiveSubmissionRejections == 1) {
            lastSubmissionRejectionWarnAtMillis = now;
            LOG.warn(
                    "Delegation token obtain submission rejected by the {}, will try again in {}",
                    executor,
                    formattedDelay,
                    rejection);
        } else if (now - lastSubmissionRejectionWarnAtMillis
                >= SUBMISSION_REJECTION_WARN_INTERVAL_MILLIS) {
            lastSubmissionRejectionWarnAtMillis = now;
            LOG.warn(
                    "Delegation token obtain submissions rejected {} times without an obtain starting, the latest by the {}, will try again in {}",
                    consecutiveSubmissionRejections,
                    executor,
                    formattedDelay);
        } else {
            LOG.debug(
                    "Delegation token obtain submission rejected again by the {}, will try again in {}",
                    executor,
                    formattedDelay);
        }
    }

    @VisibleForTesting
    void runScheduledObtainAndRetryOnFailure() {
        synchronized (stateLock) {
            if (state != State.RUNNING) {
                LOG.info("Scheduled delegation token obtain skipped, the manager is not running");
                return;
            }
        }
        // The backoff of the retries belongs to the obtain, so it is advanced under its lock.
        synchronized (obtainCycleLock) {
            try {
                obtainDistributeAndScheduleNext();
            } catch (InterruptedException e) {
                // Ignore, may happen if shutting down.
                LOG.debug("Interrupted", e);
            } catch (Exception e) {
                long delay = calculateNextRetryDelay(clock);
                long effectiveDelay;
                try {
                    effectiveDelay = scheduleNextObtainIfRunning(delay);
                } catch (Throwable schedulingFailure) {
                    // The failure of the obtain is not logged yet, so it travels with this one.
                    schedulingFailure.addSuppressed(e);
                    throw schedulingFailure;
                }
                if (effectiveDelay >= 0) {
                    LOG.warn(
                            "Failed to obtain and distribute tokens, will try again in {}",
                            TimeUtils.formatWithHighestUnit(Duration.ofMillis(effectiveDelay)),
                            e);
                } else {
                    LOG.warn(
                            "Failed to obtain and distribute tokens, no retry is scheduled because the manager or the IO executor is shutting down",
                            e);
                }
            }
        }
    }

    private void cancelScheduledObtain() {
        synchronized (stateLock) {
            obtainTaskGeneration++;
            if (scheduledObtain != null) {
                // The timer reschedules itself when the IO executor rejects the obtain, so it
                // must not interrupt its own thread.
                scheduledObtain.cancel(false);
                scheduledObtain = null;
            }
            nextScheduledAtMillis = Long.MAX_VALUE;
            obtainDispatchPending = false;
        }
    }

    /** Completes the retry of a rejected submission after the delay. */
    @VisibleForTesting
    void completeSchedulingRetry(CompletableFuture<Void> retryFuture, long delayMillis) {
        FutureUtils.completeDelayed(retryFuture, null, Duration.ofMillis(delayMillis));
    }

    /**
     * Returns the delay of the next retry of a failed obtain and advances the backoff for the retry
     * after it.
     */
    @VisibleForTesting
    long calculateNextRetryDelay(Clock clock) {
        long nowMillis = clock.millis();
        long effectiveMax;
        if (lastKnownExpiry != Long.MAX_VALUE) {
            long remaining = lastKnownExpiry - nowMillis;
            // If a failure occurs close to token expiry there may not be enough time for the
            // normal exponential backoff to complete before the token becomes invalid. Capping
            // each retry delay to one third of the remaining valid window ensures a retry always
            // happens while the token is still live, regardless of how close to expiry the
            // failure occurred.
            effectiveMax = remaining > 0 ? remaining / 3 : renewalRetryMaxBackoff;
        } else {
            effectiveMax = renewalRetryMaxBackoff;
        }
        long base = Math.min(currentRetryBackoff, effectiveMax);
        long jitter = (long) ((ThreadLocalRandom.current().nextDouble() - 0.5) * base);
        long delay = Math.max(0, Math.min(base + jitter, effectiveMax));
        currentRetryBackoff = Math.min(currentRetryBackoff * 2, renewalRetryMaxBackoff);
        return delay;
    }

    @VisibleForTesting
    long calculateObtainDelay(Clock clock, long expiry) {
        long now = clock.millis();
        long obtainDelay = Math.round(tokensRenewalTimeRatio * (expiry - now));
        LOG.debug(
                "Calculated obtain delay is {}, based on expiry {}, the ratio {} and the current time {}",
                obtainDelay,
                expiry,
                tokensRenewalTimeRatio,
                now);
        return obtainDelay;
    }

    /**
     * Stops obtaining tokens, releases the attached listener, unregisters the jobs which are still
     * registered and closes the providers. The providers are closed once, however often this is
     * called. An obtain which is in progress is not waited for, so it may overlap the close of the
     * providers.
     */
    @Override
    public void stop() {
        LOG.info("Stopping to obtain delegation tokens");

        final boolean firstStop;
        synchronized (stateLock) {
            firstStop = state != State.STOPPED;
            state = State.STOPPED;
            listener = null;
        }
        cancelScheduledObtain();

        if (firstStop) {
            unregisterAllJobs();
            closeProviders();
        }

        LOG.info("Stopped obtaining delegation tokens");
    }

    private void closeProviders() {
        for (DelegationTokenProvider provider : providers()) {
            try {
                provider.close();
            } catch (Throwable t) {
                LOG.error(
                        "Failed to close delegation token provider {}", provider.serviceName(), t);
            }
        }
    }

    @Override
    public void reobtainDelegationTokens() {
        synchronized (stateLock) {
            if (state != State.RUNNING) {
                LOG.debug(
                        "Delegation token obtain requested while the manager is not running, ignoring the request");
                return;
            }
            // A request which has not started yet covers this one too.
            if (reobtainScheduled) {
                LOG.debug("A delegation token obtain on request is already pending, coalescing");
                return;
            }
            // The cooldown is counted from the start of the obtain which served the last request.
            long now = monotonicClockMillis.getAsLong();
            long delayMillis =
                    lastReobtainAtMillis == NO_PREVIOUS_REOBTAIN
                            ? 0L
                            : Math.max(0L, lastReobtainAtMillis + reobtainCooldownMillis - now);
            // This obtain replaces the pending one, so it must not run later than it would: a
            // short-lived token could expire in between. The pending obtain serves the request as
            // well. Its deadline may be in the past while it is not handed to the IO executor yet.
            if (obtainDispatchPending) {
                delayMillis = Math.min(delayMillis, Math.max(0L, nextScheduledAtMillis - now));
            }
            reobtainScheduled = true;
            LOG.debug(
                    "Delegation token obtain requested, scheduling it in {}",
                    TimeUtils.formatWithHighestUnit(Duration.ofMillis(delayMillis)));
            scheduleObtainLocked(delayMillis);
        }
    }

    @Override
    public void registerJob(JobID jobId, Configuration jobConfiguration) throws Exception {
        final boolean previouslyRegistered = registeredJobs.contains(jobId);
        DelegationTokenProvider currentProvider = null;
        try {
            for (DelegationTokenProvider provider : providers()) {
                currentProvider = provider;
                // Every provider gets a copy of its own, so an option which plugin code sets
                // reaches neither the job configuration of the caller nor another provider.
                // clone() locks the backing map. Like the copy constructor, the copy is shallow,
                // so the values are shared.
                provider.registerJob(jobId, jobConfiguration.clone());
            }
            registeredJobs.add(jobId);
        } catch (LinkageError e) {
            // The deployment of the provider is broken, so the caller fails the process. The
            // error is only logged with the provider and passed on: there is no rollback, the
            // state which the providers hold for the job ends with the process.
            LOG.error(
                    "Failed to register job {} for provider {} with a linkage error",
                    jobId,
                    currentProvider == null ? "<none>" : currentProvider.serviceName(),
                    e);
            throw e;
        } catch (Exception e) {
            if (previouslyRegistered) {
                // A failed re-registration must not roll back: the job registered successfully
                // before and its tasks may still be running.
                LOG.error(
                        "Failed to re-register job {} for provider {}, keeping the previous registration",
                        jobId,
                        currentProvider == null ? "<none>" : currentProvider.serviceName(),
                        e);
            } else {
                // No successful registration is tracked for this job. Roll back all providers
                // (unregisterJob is idempotent). The job stays untracked even if the rollback
                // fails, so a later failed attempt rolls back again. The rollback must never
                // mask the original failure.
                try {
                    unregisterJob(jobId);
                } catch (Exception | LinkageError rollbackException) {
                    LOG.error(
                            "Failed to roll back registration of job {}", jobId, rollbackException);
                }
                LOG.error(
                        "Failed to register job {} for provider {}",
                        jobId,
                        currentProvider == null ? "<none>" : currentProvider.serviceName(),
                        e);
            }
            throw e;
        }
    }

    /**
     * Attempts to unregister the job from all providers and removes it from {@link
     * #registeredJobs}. Provider failures are logged and swallowed, so cleanup continues for the
     * other providers.
     *
     * <p>The job is removed even if cleanup fails. The manager does not retain it for a later
     * cleanup attempt. Providers are responsible for releasing any remaining state in {@link
     * DelegationTokenProvider#close()}.
     *
     * <p>Unlike in {@link #registerJob(JobID, Configuration)}, a linkage error is caught and logged
     * here like an exception. This also runs when a leader session or the process ends, where
     * failing does not fix the provider but keeps the rest of the cleanup from running.
     */
    @Override
    public void unregisterJob(JobID jobId) {
        for (DelegationTokenProvider provider : providers()) {
            try {
                provider.unregisterJob(jobId);
            } catch (Exception | LinkageError e) {
                LOG.error(
                        "Failed to unregister job {} for provider {}",
                        jobId,
                        provider.serviceName(),
                        e);
            }
        }
        registeredJobs.remove(jobId);
    }

    private void unregisterAllJobs() {
        for (JobID jobId : registeredJobs) {
            try {
                unregisterJob(jobId);
            } catch (Exception | LinkageError e) {
                // Guards the cleanup of the other jobs against an error which the unregistration
                // does not handle, like a failing serviceName() of a broken plugin.
                LOG.error("Failed to unregister job {}", jobId, e);
            }
        }
    }

    private Collection<DelegationTokenProvider> providers() {
        return delegationTokenProviderRepository.delegationTokenProviders.values();
    }

    /** Lifecycle of the manager, tokens are obtained while it is running. */
    private enum State {
        CREATED,
        RUNNING,
        STOPPED
    }
}
