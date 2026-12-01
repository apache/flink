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
import org.apache.flink.core.plugin.PluginManager;
import org.apache.flink.core.plugin.TestingPluginManager;
import org.apache.flink.core.security.token.DelegationTokenProvider;
import org.apache.flink.core.security.token.DelegationTokenReceiver;
import org.apache.flink.core.testutils.CheckedThread;
import org.apache.flink.core.testutils.ManuallyTriggeredScheduledExecutorService;
import org.apache.flink.core.testutils.OneShotLatch;
import org.apache.flink.runtime.testutils.CommonTestUtils;
import org.apache.flink.testutils.logging.LoggerAuditingExtension;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.clock.ManualClock;
import org.apache.flink.util.concurrent.ManuallyTriggeredScheduledExecutor;
import org.apache.flink.util.concurrent.ScheduledExecutor;
import org.apache.flink.util.function.SupplierWithException;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static java.time.Instant.ofEpochMilli;
import static org.apache.flink.configuration.ConfigurationUtils.getBooleanConfigOption;
import static org.apache.flink.configuration.SecurityOptions.DELEGATION_TOKENS_RENEWAL_RETRY_INITIAL_BACKOFF;
import static org.apache.flink.configuration.SecurityOptions.DELEGATION_TOKENS_RENEWAL_RETRY_MAX_BACKOFF;
import static org.apache.flink.configuration.SecurityOptions.DELEGATION_TOKENS_RENEWAL_TIME_RATIO;
import static org.apache.flink.configuration.SecurityOptions.DELEGATION_TOKENS_REOBTAIN_COOLDOWN;
import static org.apache.flink.core.security.token.DelegationTokenProvider.CONFIG_PREFIX;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Test for {@link DelegationTokenManager}. */
public class DefaultDelegationTokenManagerTest {

    @RegisterExtension
    private final LoggerAuditingExtension loggerAuditingExtension =
            new LoggerAuditingExtension(
                    DefaultDelegationTokenManager.class, org.slf4j.event.Level.DEBUG);

    /** Bounds the waits for other threads, so that a regression fails a test and not hangs it. */
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    private static final long WAIT_INTERVAL_MILLIS = 10L;

    private final List<DefaultDelegationTokenManager> managers = new ArrayList<>();

    @AfterEach
    void stopManagers() {
        managers.forEach(DefaultDelegationTokenManager::stop);
    }

    @Test
    public void configurationIsNullMustFailFast() {
        assertThatThrownBy(() -> new DefaultDelegationTokenManager(null, null, null, null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("Flink configuration must not be null");
    }

    @Test
    void providerWithoutReceiverFailsTheConstruction() {
        assertThatThrownBy(
                        () ->
                                new DefaultDelegationTokenManager(
                                        disabled("hadoopfs", "hbase", "test", "throw"),
                                        pluginManager(
                                                List.of(
                                                        TestingDelegationTokenProvider
                                                                .withoutExpiry("lonely")),
                                                List.of()),
                                        null,
                                        null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Missing receivers: lonely");
    }

    @Test
    void oneShotObtainHandsTheTokensOfAllProvidersToTheCaller() throws Exception {
        final TestingDelegationTokenProvider a =
                TestingDelegationTokenProvider.validUntil("a", 100L);
        final TestingDelegationTokenProvider b = TestingDelegationTokenProvider.withoutExpiry("b");
        final DelegationTokenContainer container = new DelegationTokenContainer();

        manager(a, b).obtainDelegationTokens(container);

        assertThat(container.getTokens()).containsOnlyKeys("a", "b");
        assertThat(container.getTokens().get("a")).isEqualTo(a.tokens());
        assertThat(container.getTokens().get("b")).isEqualTo(b.tokens());
    }

    @Test
    public void checkProviderAndReceiverConsistencyShouldNotThrowWhenNothingLoaded() {
        DefaultDelegationTokenManager.checkProviderAndReceiverConsistency(
                Collections.emptyMap(), Collections.emptyMap());
    }

    @Test
    public void checkProviderAndReceiverConsistencyShouldThrowWhenMissingReceiver() {
        Map<String, DelegationTokenProvider> providers = new HashMap<>();
        providers.put("test", new TestDelegationTokenProvider());

        IllegalStateException e =
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                DefaultDelegationTokenManager.checkProviderAndReceiverConsistency(
                                        providers, Collections.emptyMap()));
        assertTrue(e.getMessage().contains("Missing receivers: test"));
    }

    @Test
    public void checkProviderAndReceiverConsistencyShouldThrowWhenMissingProvider() {
        Map<String, DelegationTokenReceiver> receivers = new HashMap<>();
        receivers.put("test", new TestDelegationTokenReceiver());

        IllegalStateException e =
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                DefaultDelegationTokenManager.checkProviderAndReceiverConsistency(
                                        Collections.emptyMap(), receivers));
        assertTrue(e.getMessage().contains("Missing providers: test"));
    }

    @Test
    public void checkProviderAndReceiverConsistencyShouldNotThrowWhenBothLoaded() {
        Map<String, DelegationTokenProvider> providers = new HashMap<>();
        providers.put("test", new TestDelegationTokenProvider());
        Map<String, DelegationTokenReceiver> receivers = new HashMap<>();
        receivers.put("test", new TestDelegationTokenReceiver());

        DefaultDelegationTokenManager.checkProviderAndReceiverConsistency(providers, receivers);

        assertEquals(1, providers.size());
        assertTrue(providers.containsKey("test"));
        assertEquals(1, receivers.size());
        assertTrue(receivers.containsKey("test"));
    }

    @Test
    public void calculateObtainDelayShouldConsiderTheTimeRatio() {
        Configuration configuration = new Configuration();
        configuration.set(getBooleanConfigOption(CONFIG_PREFIX + ".throw.enabled"), false);
        configuration.set(DELEGATION_TOKENS_RENEWAL_TIME_RATIO, 0.5);
        DefaultDelegationTokenManager delegationTokenManager =
                new DefaultDelegationTokenManager(configuration, null, null, null);

        Clock constantClock = Clock.fixed(ofEpochMilli(100), ZoneId.systemDefault());
        assertEquals(50, delegationTokenManager.calculateObtainDelay(constantClock, 200));
    }

    @Test
    public void calculateNextRetryDelayShouldDoubleOnConsecutiveFailures() {
        long initialMs = Duration.ofSeconds(10).toMillis();
        Configuration configuration = new Configuration();
        configuration.set(getBooleanConfigOption(CONFIG_PREFIX + ".throw.enabled"), false);
        configuration.set(DELEGATION_TOKENS_RENEWAL_RETRY_INITIAL_BACKOFF, Duration.ofSeconds(10));
        configuration.set(DELEGATION_TOKENS_RENEWAL_RETRY_MAX_BACKOFF, Duration.ofMinutes(5));
        DefaultDelegationTokenManager manager =
                new DefaultDelegationTokenManager(configuration, null, null, null);

        Clock clock = Clock.fixed(ofEpochMilli(0), ZoneId.systemDefault());
        long delay1 = manager.calculateNextRetryDelay(clock);
        long delay2 = manager.calculateNextRetryDelay(clock);
        long delay3 = manager.calculateNextRetryDelay(clock);

        // Each delay should be within [0, 2 * initial * 2^(n-1)] accounting for ±50% jitter.
        assertTrue(delay1 >= 0 && delay1 <= initialMs * 2);
        assertTrue(delay2 >= 0 && delay2 <= initialMs * 4);
        assertTrue(delay3 >= 0 && delay3 <= initialMs * 8);
        // The base must have doubled: currentRetryBackoff after 3 calls is min(80s, 5min) = 80s.
        assertEquals(Duration.ofSeconds(80).toMillis(), manager.currentRetryBackoff);
    }

    @Test
    public void calculateNextRetryDelayShouldResetAfterSuccess() {
        long initialMs = Duration.ofSeconds(10).toMillis();
        Configuration configuration = new Configuration();
        configuration.set(getBooleanConfigOption(CONFIG_PREFIX + ".throw.enabled"), false);
        configuration.set(DELEGATION_TOKENS_RENEWAL_RETRY_INITIAL_BACKOFF, Duration.ofSeconds(10));
        configuration.set(DELEGATION_TOKENS_RENEWAL_RETRY_MAX_BACKOFF, Duration.ofMinutes(5));
        DefaultDelegationTokenManager manager =
                new DefaultDelegationTokenManager(configuration, null, null, null);

        // Ramp up the backoff via two failures.
        Clock clock = Clock.fixed(ofEpochMilli(0), ZoneId.systemDefault());
        manager.calculateNextRetryDelay(clock);
        manager.calculateNextRetryDelay(clock);
        // Simulate success: reset currentRetryBackoff (as a successful obtain would).
        manager.currentRetryBackoff = initialMs;

        long delayAfterReset = manager.calculateNextRetryDelay(clock);
        assertTrue(delayAfterReset >= 0 && delayAfterReset <= initialMs * 2);
        assertEquals(initialMs * 2, manager.currentRetryBackoff);
    }

    @Test
    public void calculateNextRetryDelayShouldCapToTtlBound() {
        Configuration configuration = new Configuration();
        configuration.set(getBooleanConfigOption(CONFIG_PREFIX + ".throw.enabled"), false);
        configuration.set(DELEGATION_TOKENS_RENEWAL_RETRY_INITIAL_BACKOFF, Duration.ofSeconds(10));
        configuration.set(DELEGATION_TOKENS_RENEWAL_RETRY_MAX_BACKOFF, Duration.ofMinutes(5));
        DefaultDelegationTokenManager manager =
                new DefaultDelegationTokenManager(configuration, null, null, null);

        // Simulate a failure close to token expiry (30 s remaining). The delay must be capped
        // so that the retry happens while the token is still valid (at most 30 s / 3 = 10 s).
        Clock clock = Clock.fixed(ofEpochMilli(0), ZoneId.systemDefault());
        manager.lastKnownExpiry = Duration.ofSeconds(30).toMillis();

        long delay = manager.calculateNextRetryDelay(clock);

        // Delay must not exceed the TTL cap (30 s / 3 = 10 s), with jitter the max is 10 s.
        assertTrue(delay <= Duration.ofSeconds(10).toMillis());
        assertTrue(delay >= 0);
    }

    @Test
    void providerCanRequestAnObtainWhenAJobRegisters() throws Exception {
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor();
        final ManuallyTriggeredScheduledExecutorService ioExecutor =
                new ManuallyTriggeredScheduledExecutorService();
        final TestingDelegationTokenProvider provider =
                TestingDelegationTokenProvider.withoutExpiry("a");
        // The provider asks for an obtain when a job registers, as one with per-job tokens does.
        provider.onRegisterJob(
                (jobId, jobConfiguration) -> provider.callback().reobtainDelegationTokens());
        final DefaultDelegationTokenManager delegationTokenManager =
                manager(scheduledExecutor, ioExecutor, provider);
        delegationTokenManager.start();
        assertThat(provider.obtainCalls()).isEqualTo(1);

        JobID jobId = JobID.generate();
        delegationTokenManager.registerJob(jobId, new Configuration());

        assertThat(provider.registeredJobs()).containsExactly(jobId);
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isZero();
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.triggerAll();
        assertThat(provider.obtainCalls()).isEqualTo(2);

        // The manager tracks the job, so its end releases it.
        delegationTokenManager.stop();
        assertThat(provider.unregisteredJobs()).containsExactly(jobId);
    }

    @Test
    void obtainOnRequestIsDistributedAndKeepsASingleChainOfObtains() throws Exception {
        final DelegationTokenManagerTestHarness harness =
                new DelegationTokenManagerTestHarness(
                        new MockTokenService(
                                Clock.fixed(ofEpochMilli(1_000_000L), ZoneId.systemDefault()),
                                Duration.ofSeconds(60)));
        final List<Integer> listenerGenerations = new ArrayList<>();
        track(harness.manager()).start();
        harness.manager()
                .attachListener(
                        tokens -> listenerGenerations.add(MockTokenService.generationIn(tokens)));

        harness.manager().reobtainDelegationTokens();
        assertThat(harness.pendingObtainDelaysMillis())
                .as("the obtain on request replaces the scheduled one")
                .containsExactly(0L);
        harness.obtainIsDue();

        assertThat(harness.provider().obtainCalls()).isEqualTo(2);
        assertThat(harness.receiver().receivedGenerations()).containsExactly(1, 2);
        assertThat(listenerGenerations).containsExactly(1, 2);
        assertThat(harness.pendingObtainDelaysMillis())
                .as("the default obtain time ratio of 0.75 applied to the 60 seconds a token lives")
                .containsExactly(45_000L);
    }

    @ParameterizedTest(name = "started: {0}")
    @ValueSource(booleans = {false, true})
    void stopShouldUnregisterJobsThenCloseProvidersOnce(boolean started) throws Exception {
        final TestingDelegationTokenProvider provider =
                TestingDelegationTokenProvider.withoutExpiry("a");
        final DefaultDelegationTokenManager delegationTokenManager = startableManager(provider);
        if (started) {
            delegationTokenManager.start();
        }
        final JobID firstJobId = JobID.generate();
        final JobID secondJobId = JobID.generate();
        delegationTokenManager.registerJob(firstJobId, new Configuration());
        delegationTokenManager.registerJob(secondJobId, new Configuration());

        // stop() is the end of the manager: it unregisters the jobs while the providers are
        // still usable and only then closes the providers. A repeated stop() must not close
        // them again, the SPI promises that close() is called at most once.
        delegationTokenManager.stop();
        delegationTokenManager.stop();

        assertThat(provider.lifecycleCalls())
                .containsExactly(
                        "registerJob", "registerJob", "unregisterJob", "unregisterJob", "close");
        assertThat(provider.unregisteredJobs()).containsExactlyInAnyOrder(firstJobId, secondJobId);
    }

    @Test
    void failedStartShouldCloseProviders() {
        final TestingDelegationTokenProvider provider =
                TestingDelegationTokenProvider.withoutExpiry("a").returningNoTokens();
        final DefaultDelegationTokenManager delegationTokenManager = startableManager(provider);

        // The first obtain fails, so the process does not come up.
        assertThatThrownBy(delegationTokenManager::start)
                .isInstanceOf(FlinkRuntimeException.class)
                .hasRootCauseMessage("Obtained delegation tokens must not be null");
        assertThat(provider.lifecycleCalls()).containsExactly("close");

        // The owner of the manager may still stop it when it cleans up.
        delegationTokenManager.stop();
        assertThat(provider.lifecycleCalls()).containsExactly("close");
    }

    @ParameterizedTest(name = "linkage error: {0}")
    @ValueSource(booleans = {false, true})
    void failingCloseOfAProviderStillClosesTheOthers(boolean linkageError) {
        // Both providers fail, so whichever is closed first, the other one must be closed too.
        final TestingDelegationTokenProvider a =
                TestingDelegationTokenProvider.withoutExpiry("a")
                        .failingCloseWith(providerFailure(linkageError));
        final TestingDelegationTokenProvider b =
                TestingDelegationTokenProvider.withoutExpiry("b")
                        .failingCloseWith(providerFailure(linkageError));

        manager(a, b).stop();

        assertThat(a.lifecycleCalls()).containsExactly("close");
        assertThat(b.lifecycleCalls()).containsExactly("close");
    }

    @Test
    void failedFirstRegistrationRollsBackEveryProvider() throws Exception {
        final TestingDelegationTokenProvider accepting =
                TestingDelegationTokenProvider.withoutExpiry("a");
        final TestingDelegationTokenProvider rejecting =
                TestingDelegationTokenProvider.withoutExpiry("b");
        final DefaultDelegationTokenManager delegationTokenManager = manager(accepting, rejecting);
        final JobID otherJobId = JobID.generate();
        delegationTokenManager.registerJob(otherJobId, new Configuration());

        // The first registration of a job fails. (A failed re-registration keeps the previous
        // registration instead, see failedReregistrationMustNotWipePreviousRegistration.)
        final IllegalStateException failure = new IllegalStateException("provider rejects");
        rejecting.failingRegisterWith(failure);
        final JobID jobId = JobID.generate();
        assertThatThrownBy(() -> delegationTokenManager.registerJob(jobId, new Configuration()))
                .isSameAs(failure);

        // Whichever provider was asked first, the rollback reaches both of them and leaves the
        // other job alone.
        assertThat(accepting.unregisteredJobs()).containsExactly(jobId);
        assertThat(rejecting.unregisteredJobs()).containsExactly(jobId);
        assertThat(accepting.registeredJobs()).containsExactly(otherJobId);
        assertThat(rejecting.registeredJobs()).containsExactly(otherJobId);

        // The failed registration is not tracked, so stop() only unregisters the other job.
        delegationTokenManager.stop();
        assertThat(accepting.unregisteredJobs()).containsExactly(jobId, otherJobId);
        assertThat(rejecting.unregisteredJobs()).containsExactly(jobId, otherJobId);
    }

    @ParameterizedTest(name = "previously registered: {0}")
    @ValueSource(booleans = {false, true})
    void linkageErrorInRegisterJobIsLoggedAndPassedOn(boolean previouslyRegistered)
            throws Exception {
        final NoClassDefFoundError linkageError =
                new NoClassDefFoundError("provider library is missing");
        final TestingDelegationTokenProvider provider =
                TestingDelegationTokenProvider.withoutExpiry("a");
        final DefaultDelegationTokenManager delegationTokenManager = manager(provider);
        JobID jobId = JobID.generate();
        if (previouslyRegistered) {
            delegationTokenManager.registerJob(jobId, new Configuration());
        }
        provider.failingRegisterWith(linkageError);

        // A LinkageError means that the deployment of the provider is broken. It is not a
        // rejection of the registration: it reaches the caller as it is, which fails the
        // process, so the manager does not roll back. A job which is registered already is not
        // rolled back for an exception either, there the log tells the two apart.
        assertThatThrownBy(() -> delegationTokenManager.registerJob(jobId, new Configuration()))
                .isSameAs(linkageError);

        assertThat(provider.unregisteredJobs()).as("a LinkageError is not rolled back").isEmpty();
        assertThat(loggerAuditingExtension.getEvents())
                .as("the log names the job and the provider which failed")
                .anySatisfy(
                        event -> {
                            assertThat(event.getLevel()).isEqualTo(Level.ERROR);
                            assertThat(event.getThrown()).isSameAs(linkageError);
                            assertThat(event.getMessage().getFormattedMessage())
                                    .contains(jobId.toString())
                                    .contains("for provider a with a linkage error");
                        });

        // The failed attempt does not change whether the manager tracks the job.
        delegationTokenManager.stop();
        assertThat(provider.unregisteredJobs())
                .containsExactlyElementsOf(
                        previouslyRegistered ? List.of(jobId) : Collections.emptyList());
    }

    @ParameterizedTest(name = "linkage error: {0}")
    @ValueSource(booleans = {false, true})
    void unregisterJobShouldContinueWithOtherProvidersAfterProviderFailure(boolean linkageError)
            throws Exception {
        final TestingDelegationTokenProvider a =
                TestingDelegationTokenProvider.withoutExpiry("a")
                        .failingUnregisterWith(providerFailure(linkageError));
        final TestingDelegationTokenProvider b =
                TestingDelegationTokenProvider.withoutExpiry("b")
                        .failingUnregisterWith(providerFailure(linkageError));
        final DefaultDelegationTokenManager delegationTokenManager = manager(a, b);

        JobID jobId = JobID.generate();
        delegationTokenManager.registerJob(jobId, new Configuration());

        // Both providers fail, so whichever is asked first, the cleanup must reach the other one.
        delegationTokenManager.unregisterJob(jobId);

        assertThat(a.unregisteredJobs()).containsExactly(jobId);
        assertThat(b.unregisteredJobs()).containsExactly(jobId);

        // The manager dropped the job although the providers failed, so stop() does not
        // unregister it a second time.
        delegationTokenManager.stop();
        assertThat(a.unregisteredJobs()).containsExactly(jobId);
        assertThat(b.unregisteredJobs()).containsExactly(jobId);
    }

    @ParameterizedTest(name = "linkage error: {0}")
    @ValueSource(booleans = {false, true})
    void failingUnregistrationMustNotKeepLeaderSessionOrManagerFromEnding(boolean linkageError)
            throws Exception {
        final TestingDelegationTokenProvider failing =
                TestingDelegationTokenProvider.withoutExpiry("a")
                        .failingUnregisterWith(providerFailure(linkageError));
        final TestingDelegationTokenProvider healthy =
                TestingDelegationTokenProvider.withoutExpiry("b");
        final DefaultDelegationTokenManager delegationTokenManager =
                startableManager(failing, healthy);
        delegationTokenManager.start();
        final DelegationTokenManager.Listener leaderSession = tokens -> {};
        delegationTokenManager.attachListener(leaderSession);
        final JobID firstJob = JobID.generate();
        final JobID secondJob = JobID.generate();
        delegationTokenManager.registerJob(firstJob, new Configuration());
        delegationTokenManager.registerJob(secondJob, new Configuration());

        // If this threw, the ResourceManager could not end its leader session, and the next
        // leader session of the process only starts when the previous one has ended.
        delegationTokenManager.detachListener(leaderSession);

        assertThat(failing.unregisteredJobs()).containsExactlyInAnyOrder(firstJob, secondJob);
        assertThat(healthy.unregisteredJobs()).containsExactlyInAnyOrder(firstJob, secondJob);

        // stop() cleans up the job of the next leader session and must still close the providers.
        final JobID thirdJob = JobID.generate();
        delegationTokenManager.attachListener(tokens -> {});
        delegationTokenManager.registerJob(thirdJob, new Configuration());
        delegationTokenManager.stop();

        assertThat(failing.unregisteredJobs())
                .containsExactlyInAnyOrder(firstJob, secondJob, thirdJob);
        assertThat(healthy.unregisteredJobs())
                .containsExactlyInAnyOrder(firstJob, secondJob, thirdJob);
        assertThat(failing.lifecycleCalls()).endsWith("unregisterJob", "close");
        assertThat(healthy.lifecycleCalls()).endsWith("unregisterJob", "close");
    }

    private static Throwable providerFailure(boolean linkageError) {
        return linkageError
                ? new NoClassDefFoundError("provider library is missing")
                : new IllegalStateException("provider failed");
    }

    @Test
    void reobtainShouldCoalesceRequestsUntilTheObtainStarts() throws Exception {
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor();
        final ManuallyTriggeredScheduledExecutorService ioExecutor =
                new ManuallyTriggeredScheduledExecutorService();

        AtomicInteger obtains = new AtomicInteger(0);
        DefaultDelegationTokenManager delegationTokenManager =
                track(
                        new DefaultDelegationTokenManager(
                                hermeticCooldownConfig(Duration.ofMillis(60_000)),
                                null,
                                scheduledExecutor,
                                ioExecutor) {
                            @Override
                            protected Optional<Long> obtainDelegationTokensAndGetExpiry(
                                    DelegationTokenContainer container) {
                                obtains.incrementAndGet();
                                return super.obtainDelegationTokensAndGetExpiry(container);
                            }
                        });
        delegationTokenManager.start();
        // Only count the obtain serving the coalesced requests, not start()'s inline one.
        obtains.set(0);

        // Two requests before the obtain runs must be coalesced into a single scheduled obtain.
        delegationTokenManager.reobtainDelegationTokens();
        delegationTokenManager.reobtainDelegationTokens();
        assertThat(scheduledExecutor.getActiveScheduledTasks()).hasSize(1);
        // The second request must be a true no-op: it must not cancel and reschedule a new future
        // (which would also leave a single *active* task). getAllScheduledTasks() includes
        // cancelled futures, so it stays 1 only if the second request was genuinely coalesced.
        assertThat(scheduledExecutor.getAllScheduledTasks()).hasSize(1);

        // The obtain which the IO executor has not started yet also covers a request.
        scheduledExecutor.triggerScheduledTasks();
        delegationTokenManager.reobtainDelegationTokens();
        assertThat(scheduledExecutor.getAllScheduledTasks()).isEmpty();

        ioExecutor.triggerAll();
        assertThat(obtains).hasValue(1);
        assertThat(scheduledExecutor.getAllScheduledTasks()).isEmpty();

        // The obtain has run, so the next request needs a new one.
        delegationTokenManager.reobtainDelegationTokens();
        assertThat(scheduledExecutor.getActiveScheduledTasks()).hasSize(1);
    }

    @ParameterizedTest(name = "request at {0}s, obtain delay {1}ms, inline I/O {2}")
    @CsvSource({
        "10, 5000, false",
        "15, 0, false",
        "16, 0, false",
        "10, 5000, true",
        "15, 0, true",
        "16, 0, true"
    })
    void reobtainMustPreserveEarlierScheduledObtain(
            long requestTimeSeconds, long expectedDelayMillis, boolean inlineIo) throws Exception {
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor();
        final ManuallyTriggeredScheduledExecutorService ioExecutor =
                new ManuallyTriggeredScheduledExecutorService() {
                    @Override
                    public void execute(Runnable command) {
                        if (inlineIo) {
                            command.run();
                        } else {
                            super.execute(command);
                        }
                    }
                };
        final ManualClock clock = new ManualClock();
        final AtomicInteger obtains = new AtomicInteger();
        final Configuration configuration = hermeticCooldownConfig(Duration.ofMinutes(1));
        configuration.set(DELEGATION_TOKENS_RENEWAL_TIME_RATIO, 0.75);
        final DefaultDelegationTokenManager manager =
                track(
                        new DefaultDelegationTokenManager(
                                configuration,
                                null,
                                scheduledExecutor,
                                ioExecutor,
                                wallClock(clock),
                                clock::relativeTimeMillis) {
                            @Override
                            protected Optional<Long> obtainDelegationTokensAndGetExpiry(
                                    DelegationTokenContainer container) {
                                final long validityMillis =
                                        obtains.incrementAndGet() == 2 ? 20_000L : 300_000L;
                                return Optional.of(clock.absoluteTimeMillis() + validityMillis);
                            }
                        });
        manager.start();
        manager.reobtainDelegationTokens();
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.triggerAll();
        assertThat(obtains).hasValue(2);
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isEqualTo(15_000L);

        // A timer which has not handed its obtain to the IO executor bounds the delay, also once
        // its deadline has passed.
        clock.advanceTime(Duration.ofSeconds(requestTimeSeconds));
        manager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isEqualTo(expectedDelayMillis);

        clock.advanceTime(Duration.ofMillis(expectedDelayMillis));
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.triggerAll();
        assertThat(obtains).hasValue(3);
    }

    @Test
    void reobtainFromInlineObtainMustRespectCooldown() throws Exception {
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor();
        final ManuallyTriggeredScheduledExecutorService ioExecutor =
                new ManuallyTriggeredScheduledExecutorService() {
                    @Override
                    public void execute(Runnable command) {
                        command.run();
                    }
                };
        final ManualClock clock = new ManualClock();
        final AtomicInteger obtains = new AtomicInteger();
        final Configuration configuration = hermeticCooldownConfig(Duration.ofMinutes(1));
        configuration.set(DELEGATION_TOKENS_RENEWAL_TIME_RATIO, 1.0);
        final DefaultDelegationTokenManager manager =
                track(
                        new DefaultDelegationTokenManager(
                                configuration,
                                null,
                                scheduledExecutor,
                                ioExecutor,
                                wallClock(clock),
                                clock::relativeTimeMillis) {
                            @Override
                            protected Optional<Long> obtainDelegationTokensAndGetExpiry(
                                    DelegationTokenContainer container) {
                                if (obtains.incrementAndGet() == 2) {
                                    clock.advanceTime(Duration.ofSeconds(10));
                                    reobtainDelegationTokens();
                                    return Optional.of(clock.absoluteTimeMillis() + 300_000L);
                                }
                                return Optional.empty();
                            }
                        });
        manager.start();
        manager.reobtainDelegationTokens();
        scheduledExecutor.triggerScheduledTasks();

        assertThat(obtains).hasValue(2);
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isEqualTo(50_000L);

        clock.advanceTime(Duration.ofSeconds(50));
        scheduledExecutor.triggerScheduledTasks();
        assertThat(obtains).hasValue(3);
        assertThat(scheduledExecutor.getActiveScheduledTasks()).isEmpty();
    }

    @Test
    void scheduledObtainMustNotCancelPendingOnDemandReobtain() throws Exception {
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor();
        final ManuallyTriggeredScheduledExecutorService ioExecutor =
                new ManuallyTriggeredScheduledExecutorService();

        DefaultDelegationTokenManager delegationTokenManager =
                track(
                        new DefaultDelegationTokenManager(
                                hermeticCooldownConfig(Duration.ofMillis(60_000)),
                                null,
                                scheduledExecutor,
                                ioExecutor));
        delegationTokenManager.start();

        // An on-demand re-obtain is scheduled (e.g. a freshly registered job).
        delegationTokenManager.reobtainDelegationTokens();
        assertThat(scheduledExecutor.getAllScheduledTasks()).hasSize(1);
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isZero();

        // A scheduled obtain that was already running completes and tries to install its own
        // successor. It must NOT cancel the pending on-demand re-obtain: the request would be
        // lost while it still counts as pending, so later requests would be coalesced into it.
        delegationTokenManager.scheduleNextObtainIfRunning(999_999L);

        // No cancel+reschedule happened (still a single schedule call) and the pending future is
        // still the immediate on-demand one, not the 999_999ms scheduled one.
        assertThat(scheduledExecutor.getAllScheduledTasks()).hasSize(1);
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isZero();

        // Once the on-demand obtain has started, the next obtain can be scheduled normally
        // again.
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.triggerAll();
        delegationTokenManager.scheduleNextObtainIfRunning(123L);
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isEqualTo(123L);
    }

    @ParameterizedTest(name = "request {0} ms after the last obtain on request waits {1} ms")
    @CsvSource({"10000, 50000", "59999, 1", "60000, 0", "70000, 0"})
    void reobtainIsDeferredUntilTheCooldownElapsed(long elapsedMillis, long expectedDelayMillis)
            throws Exception {
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor();
        final ManuallyTriggeredScheduledExecutorService ioExecutor =
                new ManuallyTriggeredScheduledExecutorService();
        final ManualClock clock = new ManualClock();
        final DefaultDelegationTokenManager delegationTokenManager =
                manualTimeManager(
                        hermeticCooldownConfig(Duration.ofMinutes(1)),
                        clock,
                        scheduledExecutor,
                        ioExecutor);

        delegationTokenManager.start();

        // The first re-obtain after a quiet period runs immediately (no cooldown applies).
        delegationTokenManager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isZero();
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.triggerAll();

        // The next one is deferred until the cooldown has elapsed since that obtain started.
        clock.advanceTime(Duration.ofMillis(elapsedMillis));
        delegationTokenManager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isEqualTo(expectedDelayMillis);
    }

    @ParameterizedTest(name = "second request deferred past the end of the session: {0}")
    @ValueSource(booleans = {false, true})
    void newLeaderSessionShouldStartWithoutCooldown(boolean secondRequestDeferredPastTheSession)
            throws Exception {
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor();
        final ManuallyTriggeredScheduledExecutorService ioExecutor =
                new ManuallyTriggeredScheduledExecutorService();

        Configuration configuration = hermeticCooldownConfig(Duration.ofMillis(60_000));
        ManualClock clock = new ManualClock();
        DefaultDelegationTokenManager delegationTokenManager =
                manualTimeManager(configuration, clock, scheduledExecutor, ioExecutor);

        delegationTokenManager.start();
        final DelegationTokenManager.Listener leaderSession = tokens -> {};
        delegationTokenManager.attachListener(leaderSession);
        delegationTokenManager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isZero();
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.triggerAll();

        clock.advanceTime(Duration.ofMillis(5_000L));
        if (secondRequestDeferredPastTheSession) {
            // A second request is deferred by the cooldown and only runs when the leadership
            // is already lost.
            delegationTokenManager.reobtainDelegationTokens();
            assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isEqualTo(55_000L);
            delegationTokenManager.detachListener(leaderSession);
            clock.advanceTime(Duration.ofMillis(55_000L));
            scheduledExecutor.triggerScheduledTasks();
            ioExecutor.triggerAll();
        } else {
            delegationTokenManager.detachListener(leaderSession);
        }

        // The process gets the leadership back within the cooldown of the last obtain on
        // request. The jobs register again, and their first request must not wait for it.
        clock.advanceTime(Duration.ofMillis(5_000L));
        delegationTokenManager.attachListener(tokens -> {});
        clock.advanceTime(Duration.ofMillis(1_000L));
        delegationTokenManager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isZero();
    }

    @Test
    void requestPendingAtTheStartOfALeaderSessionKeepsItsTime() throws Exception {
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor();
        final ManuallyTriggeredScheduledExecutorService ioExecutor =
                new ManuallyTriggeredScheduledExecutorService();
        final ManualClock clock = new ManualClock();
        final DefaultDelegationTokenManager delegationTokenManager =
                manualTimeManager(
                        hermeticCooldownConfig(Duration.ofMinutes(1)),
                        clock,
                        scheduledExecutor,
                        ioExecutor);
        delegationTokenManager.start();
        final DelegationTokenManager.Listener leaderSession = tokens -> {};
        delegationTokenManager.attachListener(leaderSession);
        delegationTokenManager.reobtainDelegationTokens();
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.triggerAll();

        // A second request is deferred by the cooldown and still pending when the leader changes.
        clock.advanceTime(Duration.ofSeconds(5));
        delegationTokenManager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isEqualTo(55_000L);
        final int scheduledTasks = scheduledExecutor.getAllScheduledTasks().size();
        delegationTokenManager.detachListener(leaderSession);
        delegationTokenManager.attachListener(tokens -> {});

        // The provider may have asked for it for a reason which has nothing to do with the jobs
        // of a leader session, so it is not dropped, and a request of the new session is
        // coalesced into it.
        delegationTokenManager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isEqualTo(55_000L);
        assertThat(scheduledExecutor.getAllScheduledTasks()).hasSize(scheduledTasks);
    }

    @Test
    void successfulObtainWithoutExpiryMustResetRetryBackoff() throws Exception {
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor();
        final ManuallyTriggeredScheduledExecutorService ioExecutor =
                new ManuallyTriggeredScheduledExecutorService();
        final AtomicInteger obtains = new AtomicInteger();
        final Configuration configuration = hermeticCooldownConfig(Duration.ZERO);
        configuration.set(DELEGATION_TOKENS_RENEWAL_RETRY_INITIAL_BACKOFF, Duration.ofSeconds(1));
        configuration.set(DELEGATION_TOKENS_RENEWAL_RETRY_MAX_BACKOFF, Duration.ofSeconds(64));
        final DefaultDelegationTokenManager manager =
                track(
                        new DefaultDelegationTokenManager(
                                configuration, null, scheduledExecutor, ioExecutor) {
                            @Override
                            protected Optional<Long> obtainDelegationTokensAndGetExpiry(
                                    DelegationTokenContainer container) {
                                if (obtains.incrementAndGet() == 2) {
                                    throw new IllegalStateException("simulated obtain failure");
                                }
                                return Optional.empty();
                            }
                        });
        manager.start();
        manager.reobtainDelegationTokens();
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.triggerAll();
        assertThat(manager.currentRetryBackoff)
                .as("the failed obtain doubles the backoff of the retry after the next one")
                .isEqualTo(Duration.ofSeconds(2).toMillis());

        // The retry succeeds. No token reports an expiry, as it is the case for a provider
        // which only obtains tokens on request, so no further obtain is scheduled.
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.triggerAll();
        assertThat(obtains).hasValue(3);
        assertThat(scheduledExecutor.getActiveScheduledTasks()).isEmpty();

        assertThat(manager.currentRetryBackoff)
                .as("a later obtain on request must not inherit the backoff")
                .isEqualTo(Duration.ofSeconds(1).toMillis());
    }

    @ParameterizedTest(name = "started and stopped: {0}")
    @ValueSource(booleans = {false, true})
    void reobtainWhileNotRunningMustNotScheduleObtain(boolean startedAndStopped) throws Exception {
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor();
        final DefaultDelegationTokenManager delegationTokenManager =
                track(
                        new DefaultDelegationTokenManager(
                                hermeticCooldownConfig(Duration.ofMillis(60_000)),
                                null,
                                scheduledExecutor,
                                new ManuallyTriggeredScheduledExecutorService()));
        if (startedAndStopped) {
            delegationTokenManager.start();
            delegationTokenManager.stop();
        }

        // Providers receive the re-obtain callback already in the constructor (init), so a
        // provider can invoke it before start(): start() obtains the first tokens itself and
        // fails the process if that does not work. A provider can also still invoke it after
        // stop(), when the providers are closed. In both cases the request must be ignored.
        delegationTokenManager.reobtainDelegationTokens();

        assertThat(scheduledExecutor.getActiveScheduledTasks())
                .as("A re-obtain while the manager is not running must not schedule an obtain")
                .isEmpty();
    }

    @Test
    void schedulerFailureMustNotWedgeSubsequentReobtains() throws Exception {
        // Throws a plain RuntimeException (not a RejectedExecutionException) on the next
        // schedule() call when the flag is set, then behaves normally again.
        final AtomicBoolean throwNext = new AtomicBoolean(false);
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor() {
                    @Override
                    public ScheduledFuture<?> schedule(
                            Runnable command, long delay, TimeUnit unit) {
                        if (throwNext.compareAndSet(true, false)) {
                            throw new RuntimeException("simulated scheduler failure");
                        }
                        return super.schedule(command, delay, unit);
                    }
                };
        final DefaultDelegationTokenManager delegationTokenManager =
                manualTimeManager(
                        hermeticCooldownConfig(Duration.ofMinutes(1)),
                        new ManualClock(),
                        scheduledExecutor,
                        new ManuallyTriggeredScheduledExecutorService());
        delegationTokenManager.start();

        // The first re-obtain hits a scheduler that blows up with something other than the
        // handled RejectedExecutionException. The failure propagates to the caller.
        throwNext.set(true);
        assertThatThrownBy(delegationTokenManager::reobtainDelegationTokens)
                .isInstanceOf(RuntimeException.class)
                .hasMessage("simulated scheduler failure");

        // The scheduler is healthy again. The next re-obtain must schedule a fresh obtain
        // instead of being coalesced against the one that never got scheduled.
        delegationTokenManager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor))
                .as("a failed scheduling attempt must not start the cooldown")
                .isZero();
    }

    @ParameterizedTest(name = "configured={0}ms, submission retry={1}ms")
    @CsvSource({"0, 1000", "100, 1000", "2500, 2500"})
    void submissionRetryDelayMustRespectMinimumAndConfiguredBackoff(
            long configuredBackoffMillis, long expectedRetryMillis) throws Exception {
        try (SchedulingRejectionTestContext context =
                new SchedulingRejectionTestContext(
                        false, Duration.ofMillis(configuredBackoffMillis))) {
            context.manager.start();
            context.rejectScheduling = true;
            context.manager.reobtainDelegationTokens();
            assertThat(onlyScheduledDelayMillis(context.retryExecutor))
                    .isEqualTo(expectedRetryMillis);

            context.clock.advanceTime(Duration.ofMillis(expectedRetryMillis));
            context.retryExecutor.triggerNonPeriodicScheduledTask();
            assertThat(onlyScheduledDelayMillis(context.retryExecutor))
                    .isEqualTo(expectedRetryMillis);

            context.rejectScheduling = false;
            context.clock.advanceTime(Duration.ofMillis(expectedRetryMillis));
            context.retryExecutor.triggerNonPeriodicScheduledTask();
            context.rejectIoExecution = true;
            context.scheduledExecutor.triggerNonPeriodicScheduledTask();
            assertThat(onlyScheduledDelayMillis(context.scheduledExecutor))
                    .isEqualTo(expectedRetryMillis);

            context.clock.advanceTime(Duration.ofMillis(expectedRetryMillis));
            context.scheduledExecutor.triggerNonPeriodicScheduledTask();
            assertThat(onlyScheduledDelayMillis(context.scheduledExecutor))
                    .isEqualTo(expectedRetryMillis);

            context.rejectIoExecution = false;
            context.clock.advanceTime(Duration.ofMillis(expectedRetryMillis));
            context.scheduledExecutor.triggerNonPeriodicScheduledTask();
            context.ioExecutor.triggerAll();
            assertThat(context.obtains).hasValue(2);
        }
    }

    @Test
    void submissionRejectionsMustShareRateLimitedWarnings() throws Exception {
        try (SchedulingRejectionTestContext context = new SchedulingRejectionTestContext(false)) {
            context.manager.start();
            context.manager.reobtainDelegationTokens();
            context.rejectIoExecution = true;
            context.rejectScheduling = true;
            context.scheduledExecutor.triggerNonPeriodicScheduledTask();

            final List<LogEvent> initialRejections = submissionRejectionEvents();
            assertThat(initialRejections)
                    .extracting(LogEvent::getLevel)
                    .containsExactly(Level.WARN, Level.DEBUG);
            assertThat(initialRejections.get(0).getThrown())
                    .isInstanceOf(RejectedExecutionException.class);
            assertThat(initialRejections.get(1).getThrown()).isNull();

            context.clock.advanceTime(Duration.ofMillis(59_999L));
            context.retryExecutor.triggerNonPeriodicScheduledTask();
            assertThat(submissionRejectionEvents())
                    .extracting(LogEvent::getLevel)
                    .containsExactly(Level.WARN, Level.DEBUG, Level.DEBUG);

            context.clock.advanceTime(Duration.ofMillis(1L));
            context.manager.scheduleNextObtainIfRunning(0L);
            final List<LogEvent> rejections = submissionRejectionEvents();
            assertThat(rejections)
                    .extracting(LogEvent::getLevel)
                    .containsExactly(Level.WARN, Level.DEBUG, Level.DEBUG, Level.WARN);
            assertThat(rejections.subList(1, rejections.size()))
                    .allSatisfy(event -> assertThat(event.getThrown()).isNull());
            assertThat(rejections.get(3).getMessage().getFormattedMessage()).contains("4 times");
        }
    }

    @Test
    void startedObtainMustResetSubmissionRejectionWarnings() throws Exception {
        try (SchedulingRejectionTestContext context = new SchedulingRejectionTestContext(false)) {
            context.manager.start();
            context.rejectIoExecution = true;
            context.manager.reobtainDelegationTokens();
            context.scheduledExecutor.triggerNonPeriodicScheduledTask();
            context.clock.advanceTime(
                    Duration.ofMillis(SchedulingRejectionTestContext.RETRY_DELAY_MILLIS));
            context.scheduledExecutor.triggerNonPeriodicScheduledTask();

            // Accepting a retry timer is not recovery while the IO executor still rejects it.
            assertThat(submissionRejectionEvents())
                    .extracting(LogEvent::getLevel)
                    .containsExactly(Level.WARN, Level.DEBUG);

            context.rejectIoExecution = false;
            context.clock.advanceTime(
                    Duration.ofMillis(SchedulingRejectionTestContext.RETRY_DELAY_MILLIS));
            context.scheduledExecutor.triggerNonPeriodicScheduledTask();
            context.ioExecutor.triggerAll();
            assertThat(context.obtains).hasValue(2);

            context.rejectIoExecution = true;
            context.manager.reobtainDelegationTokens();
            context.scheduledExecutor.triggerNonPeriodicScheduledTask();
            assertThat(submissionRejectionEvents())
                    .extracting(LogEvent::getLevel)
                    .containsExactly(Level.WARN, Level.DEBUG, Level.WARN);
            assertThat(submissionRejectionEvents().get(2).getThrown())
                    .isInstanceOf(RejectedExecutionException.class);

            context.clock.advanceTime(Duration.ofMinutes(1));
            context.scheduledExecutor.triggerNonPeriodicScheduledTask();
            final List<LogEvent> rejections = submissionRejectionEvents();
            assertThat(rejections)
                    .extracting(LogEvent::getLevel)
                    .containsExactly(Level.WARN, Level.DEBUG, Level.WARN, Level.WARN);
            assertThat(rejections.get(3).getThrown()).isNull();
            assertThat(rejections.get(3).getMessage().getFormattedMessage()).contains("2 times");
        }
    }

    private List<LogEvent> submissionRejectionEvents() {
        return loggerAuditingExtension.getEvents().stream()
                .filter(
                        event ->
                                event.getMessage()
                                        .getFormattedMessage()
                                        .startsWith("Delegation token obtain submission"))
                .collect(Collectors.toList());
    }

    @ParameterizedTest(name = "periodic={0}")
    @ValueSource(booleans = {false, true})
    void schedulerRejectionMustRetryWithoutAnotherRequest(boolean periodic) throws Exception {
        try (SchedulingRejectionTestContext context =
                new SchedulingRejectionTestContext(periodic)) {
            context.rejectScheduling = true;
            context.manager.start();
            if (!periodic) {
                context.manager.reobtainDelegationTokens();
            }

            assertThat(context.obtains).hasValue(1);
            assertThat(context.scheduledExecutor.getActiveScheduledTasks()).isEmpty();
            final long retryDelay =
                    periodic
                            ? SchedulingRejectionTestContext.OBTAIN_DELAY_MILLIS
                            : SchedulingRejectionTestContext.RETRY_DELAY_MILLIS;
            assertThat(onlyScheduledDelayMillis(context.retryExecutor)).isEqualTo(retryDelay);

            context.rejectScheduling = false;
            context.clock.advanceTime(Duration.ofMillis(retryDelay));
            context.retryExecutor.triggerNonPeriodicScheduledTask();
            assertThat(onlyScheduledDelayMillis(context.scheduledExecutor)).isZero();
            context.scheduledExecutor.triggerNonPeriodicScheduledTask();
            context.ioExecutor.triggerAll();

            assertThat(context.obtains).hasValue(2);
            assertThat(context.retryExecutor.getActiveScheduledTasks()).isEmpty();
            if (periodic) {
                assertThat(onlyScheduledDelayMillis(context.scheduledExecutor))
                        .isEqualTo(SchedulingRejectionTestContext.OBTAIN_DELAY_MILLIS);
            } else {
                assertThat(context.scheduledExecutor.getActiveScheduledTasks()).isEmpty();
            }
        }
    }

    @Test
    void rejectedOnDemandReplacementMustRetainObtainProgress() throws Exception {
        try (SchedulingRejectionTestContext context = new SchedulingRejectionTestContext(true)) {
            context.manager.start();
            assertThat(onlyScheduledDelayMillis(context.scheduledExecutor))
                    .isEqualTo(SchedulingRejectionTestContext.OBTAIN_DELAY_MILLIS);

            context.rejectScheduling = true;
            context.manager.reobtainDelegationTokens();
            assertThat(context.scheduledExecutor.getActiveScheduledTasks()).isEmpty();
            assertThat(onlyScheduledDelayMillis(context.retryExecutor))
                    .isEqualTo(SchedulingRejectionTestContext.RETRY_DELAY_MILLIS);

            context.rejectScheduling = false;
            context.clock.advanceTime(
                    Duration.ofMillis(SchedulingRejectionTestContext.RETRY_DELAY_MILLIS));
            context.retryExecutor.triggerNonPeriodicScheduledTask();
            context.scheduledExecutor.triggerScheduledTasks();
            context.ioExecutor.triggerAll();

            assertThat(context.obtains).hasValue(2);
            assertThat(context.retryExecutor.getActiveScheduledTasks()).isEmpty();
            assertThat(onlyScheduledDelayMillis(context.scheduledExecutor))
                    .isEqualTo(SchedulingRejectionTestContext.OBTAIN_DELAY_MILLIS);
        }
    }

    @Test
    void ioRejectionMustRetryWithoutAnotherRequest() throws Exception {
        try (SchedulingRejectionTestContext context = new SchedulingRejectionTestContext(true)) {
            context.manager.start();
            context.rejectIoExecution = true;
            context.clock.advanceTime(
                    Duration.ofMillis(SchedulingRejectionTestContext.OBTAIN_DELAY_MILLIS));
            context.scheduledExecutor.triggerNonPeriodicScheduledTask();

            assertThat(context.obtains).hasValue(1);
            assertThat(context.ioExecutor.numQueuedRunnables()).isZero();
            assertThat(onlyScheduledDelayMillis(context.scheduledExecutor))
                    .isEqualTo(SchedulingRejectionTestContext.RETRY_DELAY_MILLIS);

            context.rejectIoExecution = false;
            context.clock.advanceTime(
                    Duration.ofMillis(SchedulingRejectionTestContext.RETRY_DELAY_MILLIS));
            context.scheduledExecutor.triggerNonPeriodicScheduledTask();
            context.ioExecutor.triggerAll();

            assertThat(context.obtains).hasValue(2);
            assertThat(onlyScheduledDelayMillis(context.scheduledExecutor))
                    .isEqualTo(SchedulingRejectionTestContext.OBTAIN_DELAY_MILLIS);
        }
    }

    @Test
    void reobtainDuringRejectedDispatchMustPreserveDueObtain() throws Exception {
        try (SchedulingRejectionTestContext context =
                new SchedulingRejectionTestContext(
                        true,
                        Duration.ofMillis(SchedulingRejectionTestContext.RETRY_DELAY_MILLIS),
                        Duration.ofMinutes(1))) {
            context.manager.start();
            context.manager.reobtainDelegationTokens();
            context.scheduledExecutor.triggerScheduledTasks();
            context.ioExecutor.triggerAll();
            assertThat(context.obtains).hasValue(2);
            assertThat(onlyScheduledDelayMillis(context.scheduledExecutor))
                    .isEqualTo(SchedulingRejectionTestContext.OBTAIN_DELAY_MILLIS);

            context.rejectIoExecution = true;
            context.beforeIoRejection = context.manager::reobtainDelegationTokens;
            context.clock.advanceTime(
                    Duration.ofMillis(SchedulingRejectionTestContext.OBTAIN_DELAY_MILLIS));
            context.scheduledExecutor.triggerScheduledTasks();

            assertThat(context.obtains).hasValue(2);
            assertThat(context.ioExecutor.numQueuedRunnables()).isZero();
            assertThat(onlyScheduledDelayMillis(context.scheduledExecutor)).isZero();
            assertThat(context.retryExecutor.getActiveScheduledTasks()).isEmpty();

            context.beforeIoRejection = () -> {};
            context.rejectIoExecution = false;
            context.scheduledExecutor.triggerScheduledTasks();
            context.ioExecutor.triggerAll();
            assertThat(context.obtains).hasValue(3);
            assertThat(onlyScheduledDelayMillis(context.scheduledExecutor))
                    .isEqualTo(SchedulingRejectionTestContext.OBTAIN_DELAY_MILLIS);
        }
    }

    @Test
    void staleIoRejectionMustNotReplaceNewerObtain() throws Exception {
        try (SchedulingRejectionTestContext context = new SchedulingRejectionTestContext(true)) {
            context.manager.start();
            context.rejectIoExecution = true;
            context.beforeIoRejection = () -> context.manager.scheduleNextObtainIfRunning(123L);
            context.clock.advanceTime(
                    Duration.ofMillis(SchedulingRejectionTestContext.OBTAIN_DELAY_MILLIS));

            // Replace the obtain after dispatch begins but before the rejection is handled.
            context.scheduledExecutor.triggerNonPeriodicScheduledTask();
            assertThat(onlyScheduledDelayMillis(context.scheduledExecutor)).isEqualTo(123L);
            assertThat(context.obtains).hasValue(1);

            context.beforeIoRejection = () -> {};
            context.rejectIoExecution = false;
            context.clock.advanceTime(Duration.ofMillis(123L));
            context.scheduledExecutor.triggerNonPeriodicScheduledTask();
            context.ioExecutor.triggerAll();

            assertThat(context.obtains).hasValue(2);
            assertThat(context.retryExecutor.getActiveScheduledTasks()).isEmpty();
            assertThat(onlyScheduledDelayMillis(context.scheduledExecutor))
                    .isEqualTo(SchedulingRejectionTestContext.OBTAIN_DELAY_MILLIS);
        }
    }

    @Test
    void ioShutdownMustNotScheduleAnotherRetry() throws Exception {
        try (SchedulingRejectionTestContext context = new SchedulingRejectionTestContext(true)) {
            context.manager.start();
            context.ioShutdown = true;
            context.scheduledExecutor.triggerNonPeriodicScheduledTask();

            assertThat(context.obtains).hasValue(1);
            assertThat(context.ioExecutor.numQueuedRunnables()).isZero();
            assertThat(context.scheduledExecutor.getActiveScheduledTasks()).isEmpty();
            assertThat(context.retryExecutor.getActiveScheduledTasks()).isEmpty();
        }
    }

    @Test
    void schedulerRejectionDuringIoShutdownSchedulesNoRetry() throws Exception {
        try (SchedulingRejectionTestContext context = new SchedulingRejectionTestContext(false)) {
            context.manager.start();
            context.rejectScheduling = true;
            context.ioShutdown = true;

            context.manager.reobtainDelegationTokens();

            assertThat(context.schedulingRetries).isEmpty();
            assertThat(context.retryExecutor.getActiveScheduledTasks()).isEmpty();

            // The request is not left pending, so a later one is not coalesced into nothing.
            context.rejectScheduling = false;
            context.ioShutdown = false;
            context.manager.reobtainDelegationTokens();
            assertThat(onlyScheduledDelayMillis(context.scheduledExecutor)).isZero();
        }
    }

    @Test
    void repeatedSchedulerRejectionsMustKeepRequestsCoalesced() throws Exception {
        try (SchedulingRejectionTestContext context = new SchedulingRejectionTestContext(false)) {
            context.manager.start();
            context.rejectScheduling = true;
            context.manager.reobtainDelegationTokens();
            context.manager.reobtainDelegationTokens();
            assertThat(context.schedulingRetries).hasSize(1);

            context.clock.advanceTime(
                    Duration.ofMillis(SchedulingRejectionTestContext.RETRY_DELAY_MILLIS));
            context.retryExecutor.triggerNonPeriodicScheduledTask();
            context.manager.reobtainDelegationTokens();
            context.manager.reobtainDelegationTokens();

            assertThat(context.schedulingRetries).hasSize(2);
            assertThat(onlyScheduledDelayMillis(context.retryExecutor))
                    .isEqualTo(SchedulingRejectionTestContext.RETRY_DELAY_MILLIS);
            assertThat(context.scheduledExecutor.getActiveScheduledTasks()).isEmpty();
            assertThat(context.obtains).hasValue(1);

            context.rejectScheduling = false;
            context.clock.advanceTime(
                    Duration.ofMillis(SchedulingRejectionTestContext.RETRY_DELAY_MILLIS));
            context.retryExecutor.triggerNonPeriodicScheduledTask();
            context.scheduledExecutor.triggerNonPeriodicScheduledTask();
            context.ioExecutor.triggerAll();

            assertThat(context.obtains).hasValue(2);
            assertThat(context.retryExecutor.getActiveScheduledTasks()).isEmpty();
            assertThat(context.scheduledExecutor.getActiveScheduledTasks()).isEmpty();
        }
    }

    @Test
    void stoppedManagerSchedulingRetryMustNotSubmitWork() throws Exception {
        try (SchedulingRejectionTestContext context = new SchedulingRejectionTestContext(false)) {
            context.manager.start();
            context.rejectScheduling = true;
            context.manager.reobtainDelegationTokens();
            assertThat(context.schedulingRetries).hasSize(1);

            context.manager.stop();
            assertThat(context.schedulingRetries.get(0)).isCancelled();
            context.rejectScheduling = false;

            // The delayed completion can still run after its logical retry was cancelled.
            context.retryExecutor.triggerNonPeriodicScheduledTask();
            assertThat(context.retryExecutor.getActiveScheduledTasks()).isEmpty();
            assertThat(context.ioExecutor.numQueuedRunnables()).isZero();
            assertThat(context.scheduledExecutor.getActiveScheduledTasks()).isEmpty();
            assertThat(context.obtains).hasValue(1);
        }
    }

    @Test
    void reRegisteredJobIsForwardedEachTimeAndUnregisteredOnce() throws Exception {
        final TestingDelegationTokenProvider provider =
                TestingDelegationTokenProvider.withoutExpiry("a");
        final DefaultDelegationTokenManager delegationTokenManager = manager(provider);
        final JobID jobId = JobID.generate();

        // A job registers again, e.g. on JobManager or ResourceManager failover. The provider is
        // told every time, idempotency is its contract, and the manager tracks the job once.
        delegationTokenManager.registerJob(jobId, new Configuration());
        delegationTokenManager.registerJob(jobId, new Configuration());
        delegationTokenManager.stop();

        assertThat(provider.lifecycleCalls())
                .containsExactly("registerJob", "registerJob", "unregisterJob", "close");
        assertThat(provider.unregisteredJobs()).containsExactly(jobId);
    }

    @Test
    void waitingReobtainMustKeepFurtherRequestsCoalesced() throws Exception {
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor();
        final List<Thread> ioThreads = new CopyOnWriteArrayList<>();
        final ThreadPoolExecutor ioExecutor =
                (ThreadPoolExecutor)
                        Executors.newFixedThreadPool(
                                3,
                                runnable -> {
                                    final Thread thread = new Thread(runnable);
                                    ioThreads.add(thread);
                                    return thread;
                                });
        final ManualClock clock = new ManualClock();
        final OneShotLatch blockedObtain = new OneShotLatch();
        final OneShotLatch releaseObtain = new OneShotLatch();
        final OneShotLatch pendingObtain = new OneShotLatch();
        final OneShotLatch subsequentObtain = new OneShotLatch();
        final AtomicInteger obtainCalls = new AtomicInteger();
        final DefaultDelegationTokenManager delegationTokenManager =
                new DefaultDelegationTokenManager(
                        hermeticCooldownConfig(Duration.ofMinutes(1)),
                        null,
                        scheduledExecutor,
                        ioExecutor,
                        wallClock(clock),
                        clock::relativeTimeMillis) {
                    @Override
                    protected Optional<Long> obtainDelegationTokensAndGetExpiry(
                            DelegationTokenContainer container) {
                        final int obtainCall = obtainCalls.incrementAndGet();
                        if (obtainCall == 2) {
                            blockedObtain.trigger();
                            releaseObtain.awaitQuietly();
                        } else if (obtainCall == 3) {
                            pendingObtain.trigger();
                        } else if (obtainCall == 4) {
                            subsequentObtain.trigger();
                        }
                        return Optional.empty();
                    }
                };

        try {
            delegationTokenManager.start();
            delegationTokenManager.reobtainDelegationTokens();
            scheduledExecutor.triggerScheduledTasks();
            blockedObtain.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            clock.advanceTime(Duration.ofMinutes(1));
            delegationTokenManager.reobtainDelegationTokens();
            scheduledExecutor.triggerScheduledTasks();
            // The second worker cannot take obtainCycleLock while the first obtain is parked,
            // so the request it serves stays pending and requests arriving now are coalesced
            // into it.
            waitUntil(
                    () ->
                            obtainCalls.get() >= 3
                                    || ioThreads.get(1).getState() == Thread.State.BLOCKED);
            assertThat(obtainCalls)
                    .as("the second obtain must wait for the obtain in progress")
                    .hasValue(2);

            for (int request = 0; request < 5; request++) {
                clock.advanceTime(Duration.ofMinutes(1));
                delegationTokenManager.reobtainDelegationTokens();
                scheduledExecutor.triggerScheduledTasks();
            }

            assertThat(ioExecutor.getTaskCount()).isEqualTo(2);
            assertThat(ioExecutor.getQueue()).isEmpty();
            assertThat(
                            ioExecutor
                                    .submit(() -> "unrelated IO completed")
                                    .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .isEqualTo("unrelated IO completed");
            assertThat(obtainCalls).hasValue(2);

            releaseObtain.trigger();
            pendingObtain.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(obtainCalls).hasValue(3);

            clock.advanceTime(Duration.ofMinutes(1));
            delegationTokenManager.reobtainDelegationTokens();
            assertThat(scheduledExecutor.getActiveScheduledTasks()).hasSize(1);
            scheduledExecutor.triggerScheduledTasks();
            subsequentObtain.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(obtainCalls).hasValue(4);
        } finally {
            releaseObtain.trigger();
            delegationTokenManager.stop();
            ioExecutor.shutdownNow();
            for (Thread thread : ioThreads) {
                thread.join(TIMEOUT.toMillis());
            }
        }
    }

    @Test
    void waitingObtainMustNotRunAfterStop() throws Exception {
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor();
        final ManuallyTriggeredScheduledExecutorService ioExecutor =
                new ManuallyTriggeredScheduledExecutorService();
        final OneShotLatch initialObtain = new OneShotLatch();
        final OneShotLatch releaseObtain = new OneShotLatch();
        final AtomicInteger obtainCalls = new AtomicInteger();
        final DefaultDelegationTokenManager manager =
                new DefaultDelegationTokenManager(
                        hermeticCooldownConfig(Duration.ZERO),
                        null,
                        scheduledExecutor,
                        ioExecutor) {
                    @Override
                    protected Optional<Long> obtainDelegationTokensAndGetExpiry(
                            DelegationTokenContainer container) {
                        if (obtainCalls.incrementAndGet() == 1) {
                            initialObtain.trigger();
                            releaseObtain.awaitQuietly();
                        }
                        return Optional.empty();
                    }
                };
        final CheckedThread initialStart =
                new CheckedThread() {
                    @Override
                    public void go() throws Exception {
                        manager.start();
                    }
                };
        final CheckedThread waitingObtain =
                new CheckedThread() {
                    @Override
                    public void go() {
                        ioExecutor.trigger();
                    }
                };

        try {
            initialStart.start();
            initialObtain.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            manager.reobtainDelegationTokens();
            scheduledExecutor.triggerScheduledTasks();
            assertThat(ioExecutor.numQueuedRunnables()).isEqualTo(1);
            waitingObtain.start();
            waitUntil(
                    () ->
                            waitingObtain.getState() == Thread.State.BLOCKED
                                    || waitingObtain.getState() == Thread.State.TERMINATED);
            assertThat(waitingObtain.getState())
                    .as("the waiting obtain must wait for the obtain in progress")
                    .isEqualTo(Thread.State.BLOCKED);

            // stop() does not wait for the obtain in progress. If it did, the wait would end here
            // and the finally block would release the obtain.
            CompletableFuture.runAsync(manager::stop)
                    .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            releaseObtain.trigger();
            initialStart.sync(TIMEOUT.toMillis());
            waitingObtain.sync(TIMEOUT.toMillis());
            assertThat(obtainCalls)
                    .as("only the initial obtain runs, the waiting one skips after stop()")
                    .hasValue(1);
        } finally {
            releaseObtain.trigger();
            manager.stop();
            for (CheckedThread thread : new CheckedThread[] {initialStart, waitingObtain}) {
                if (thread.getState() != Thread.State.NEW) {
                    thread.join(TIMEOUT.toMillis());
                }
            }
        }
    }

    @Test
    void obtainCycleLockSerializesConcurrentObtains() throws Exception {
        final OneShotLatch firstObtainStarted = new OneShotLatch();
        final OneShotLatch releaseFirstObtain = new OneShotLatch();
        final AtomicBoolean blockNextObtain = new AtomicBoolean();
        final AtomicInteger obtainsInProgress = new AtomicInteger();
        final AtomicInteger maxConcurrentObtains = new AtomicInteger();
        final DefaultDelegationTokenManager manager =
                new DefaultDelegationTokenManager(
                        hermeticCooldownConfig(Duration.ZERO),
                        null,
                        new ManuallyTriggeredScheduledExecutor(),
                        new ManuallyTriggeredScheduledExecutorService()) {
                    @Override
                    protected Optional<Long> obtainDelegationTokensAndGetExpiry(
                            DelegationTokenContainer container) {
                        maxConcurrentObtains.accumulateAndGet(
                                obtainsInProgress.incrementAndGet(), Math::max);
                        if (blockNextObtain.compareAndSet(true, false)) {
                            firstObtainStarted.trigger();
                            releaseFirstObtain.awaitQuietly();
                        }
                        obtainsInProgress.decrementAndGet();
                        return Optional.empty();
                    }
                };
        final CheckedThread firstObtain =
                new CheckedThread() {
                    @Override
                    public void go() {
                        manager.runScheduledObtainAndRetryOnFailure();
                    }
                };
        final CheckedThread secondObtain =
                new CheckedThread() {
                    @Override
                    public void go() {
                        manager.runScheduledObtainAndRetryOnFailure();
                    }
                };
        try {
            manager.start();
            blockNextObtain.set(true);
            firstObtain.start();
            firstObtainStarted.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            secondObtain.start();
            // The second obtain must wait for the first one. Without the lock it runs through
            // while the first one is still in progress, which the assertion below detects.
            waitUntil(
                    () ->
                            secondObtain.getState() == Thread.State.BLOCKED
                                    || secondObtain.getState() == Thread.State.TERMINATED);

            releaseFirstObtain.trigger();
            firstObtain.sync(TIMEOUT.toMillis());
            secondObtain.sync(TIMEOUT.toMillis());

            assertThat(maxConcurrentObtains)
                    .as("the second obtain waits for the first one")
                    .hasValue(1);
        } finally {
            releaseFirstObtain.trigger();
            for (CheckedThread obtain : List.of(firstObtain, secondObtain)) {
                if (obtain.getState() != Thread.State.NEW) {
                    obtain.join(TIMEOUT.toMillis());
                }
            }
            manager.stop();
        }
    }

    @Test
    void failedReregistrationMustNotWipePreviousRegistration() throws Exception {
        final TestingDelegationTokenProvider provider =
                TestingDelegationTokenProvider.withoutExpiry("a");
        final DefaultDelegationTokenManager delegationTokenManager = manager(provider);

        // The job registers successfully when it starts...
        JobID jobId = JobID.generate();
        delegationTokenManager.registerJob(jobId, new Configuration());
        assertThat(provider.registeredJobs()).containsExactly(jobId);

        // ...and later re-registers while still running (e.g. after a JobMaster<->RM heartbeat
        // timeout). A provider failure during the re-registration must not roll back the
        // per-job state the earlier successful registration established, or the obtains would
        // distribute token sets missing the running job until a registration retry succeeds.
        final IllegalStateException failure = new IllegalStateException("provider rejects");
        provider.failingRegisterWith(failure);
        assertThatThrownBy(() -> delegationTokenManager.registerJob(jobId, new Configuration()))
                .isSameAs(failure);

        assertThat(provider.unregisteredJobs())
                .as("A failed re-registration must keep the previous registration intact")
                .isEmpty();
        assertThat(provider.registeredJobs()).containsExactly(jobId);

        // The manager still tracks the job, so its end releases it.
        delegationTokenManager.stop();
        assertThat(provider.unregisteredJobs()).containsExactly(jobId);
    }

    @Test
    void detachListenerShouldUnregisterAllRegisteredJobsAndKeepProvidersOpen() throws Exception {
        final TestingDelegationTokenProvider provider =
                TestingDelegationTokenProvider.withoutExpiry("a");
        final DefaultDelegationTokenManager delegationTokenManager = startableManager(provider);
        delegationTokenManager.start();
        final DelegationTokenManager.Listener leaderSession = tokens -> {};
        delegationTokenManager.attachListener(leaderSession);

        final JobID firstJob = JobID.generate();
        final JobID secondJob = JobID.generate();
        delegationTokenManager.registerJob(firstJob, new Configuration());
        delegationTokenManager.registerJob(secondJob, new Configuration());
        assertThat(provider.registeredJobs()).containsExactlyInAnyOrder(firstJob, secondJob);

        // detachListener() ends the leader session. Jobs still running re-register with the next
        // leader (registerJob is idempotent by contract), while jobs that reached a terminal
        // state when no leader was active never re-register, and their per-job provider state
        // must be released here or it leaks for the process lifetime.
        delegationTokenManager.detachListener(leaderSession);

        assertThat(provider.registeredJobs())
                .as("detachListener() must release the per-job state of every registered job")
                .isEmpty();
        // The providers are initialized once and keep obtaining tokens for the process, also
        // for the next leader session, so only stop() closes them.
        assertThat(provider.lifecycleCalls())
                .as("The end of a leader session must not close the providers")
                .doesNotContain("close");

        final JobID nextSessionJob = JobID.generate();
        delegationTokenManager.attachListener(tokens -> {});
        delegationTokenManager.registerJob(nextSessionJob, new Configuration());
        assertThat(provider.registeredJobs()).containsExactly(nextSessionJob);
    }

    @Test
    void detachOfAnotherListenerMustKeepRegisteredJobs() throws Exception {
        final TestingDelegationTokenProvider provider =
                TestingDelegationTokenProvider.withoutExpiry("a");
        final DefaultDelegationTokenManager delegationTokenManager = startableManager(provider);
        delegationTokenManager.start();
        delegationTokenManager.attachListener(tokens -> {});
        final JobID jobId = JobID.generate();
        delegationTokenManager.registerJob(jobId, new Configuration());

        // A listener which is not the attached one does not end the current leader session.
        delegationTokenManager.detachListener(tokens -> {});

        assertThat(provider.registeredJobs()).containsExactly(jobId);
        assertThat(provider.unregisteredJobs()).isEmpty();
    }

    @Test
    void failedRegistrationIsNotTrackedUntilARetrySucceeds() throws Exception {
        final TestingDelegationTokenProvider provider =
                TestingDelegationTokenProvider.withoutExpiry("a");
        final DefaultDelegationTokenManager delegationTokenManager = manager(provider);
        final JobID jobId = JobID.generate();
        final IllegalStateException failure = new IllegalStateException("provider rejects");

        // Registration stores job state and then fails. Rollback also fails,
        // leaving the state in the provider.
        provider.failingRegisterWith(failure)
                .failingUnregisterWith(new IllegalStateException("provider keeps the job"));
        assertThatThrownBy(() -> delegationTokenManager.registerJob(jobId, new Configuration()))
                .isSameAs(failure);
        assertThat(provider.registeredJobs()).containsExactly(jobId);

        // Allow cleanup to succeed, but keep registration failing. No successful registration
        // should be tracked, so the next failed attempt must roll back the leftover state.
        provider.failingUnregisterWith(null);
        assertThatThrownBy(() -> delegationTokenManager.registerJob(jobId, new Configuration()))
                .isSameAs(failure);
        assertThat(provider.registeredJobs())
                .as("a failed registration retry removes leftover provider state")
                .isEmpty();

        // Recovery must track the successful retry so stop() cleans it up.
        provider.failingRegisterWith(null);
        delegationTokenManager.registerJob(jobId, new Configuration());
        assertThat(provider.registeredJobs()).containsExactly(jobId);

        delegationTokenManager.stop();
        assertThat(provider.registeredJobs())
                .as("stop() releases the successfully registered job")
                .isEmpty();
    }

    @Test
    void cooldownMustSpaceObtainExecutionsNotRequests() throws Exception {
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor();
        final ManuallyTriggeredScheduledExecutorService ioExecutor =
                new ManuallyTriggeredScheduledExecutorService();

        ManualClock clock = new ManualClock();
        DefaultDelegationTokenManager delegationTokenManager =
                manualTimeManager(
                        hermeticCooldownConfig(Duration.ofMillis(60_000)),
                        clock,
                        scheduledExecutor,
                        ioExecutor);

        delegationTokenManager.start();

        // The first request runs immediately.
        delegationTokenManager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isZero();
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.triggerAll();

        // A request at t0+1s is deferred by 59s: its obtain runs at t0+60s.
        clock.advanceTime(Duration.ofMillis(1_000L));
        delegationTokenManager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isEqualTo(59_000L);
        clock.advanceTime(Duration.ofMillis(59_000L));
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.triggerAll();

        // The option documents a minimum time between two consecutive on-demand OBTAINS, so a
        // request arriving just after the deferred obtain ran must be deferred by a full
        // cooldown measured from that obtain's execution, not run (almost) immediately because
        // the previous REQUEST arrived one cooldown ago.
        clock.advanceTime(Duration.ofMillis(1_000L));
        delegationTokenManager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor))
                .as("The cooldown must space obtain executions, not requests")
                .isEqualTo(59_000L);
    }

    @Test
    void broughtForwardReobtainMustMoveCooldownAnchor() throws Exception {
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor();
        final ManuallyTriggeredScheduledExecutorService ioExecutor =
                new ManuallyTriggeredScheduledExecutorService();

        ManualClock clock = new ManualClock();
        DefaultDelegationTokenManager delegationTokenManager =
                manualTimeManager(
                        hermeticCooldownConfig(Duration.ofMillis(60_000)),
                        clock,
                        scheduledExecutor,
                        ioExecutor);

        delegationTokenManager.start();

        delegationTokenManager.reobtainDelegationTokens();
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.triggerAll();

        // 10s later a second request is cooldown-deferred by 50s (would run at t0+60s).
        clock.advanceTime(Duration.ofMillis(10_000L));
        delegationTokenManager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isEqualTo(50_000L);

        // A completed obtain (successful or a failure retry) brings the pending on-demand obtain
        // forward to +5s, so the coalesced obtain actually executes at t0+15s.
        delegationTokenManager.scheduleNextObtainIfRunning(5_000L);
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isEqualTo(5_000L);
        clock.advanceTime(Duration.ofMillis(5_000L));
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.triggerAll();

        // The next request must measure its cooldown from the brought-forward execution
        // (t0+15s), not from the originally scheduled t0+60s. Otherwise it would defer
        // beyond a full cooldown (104s here instead of 59s).
        clock.advanceTime(Duration.ofMillis(1_000L));
        delegationTokenManager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor))
                .as("The cooldown anchor must follow a brought-forward on-demand obtain")
                .isEqualTo(59_000L);
    }

    @Test
    void failedBringForwardMustPreservePreviousCooldownAnchor() throws Exception {
        final AtomicBoolean throwNext = new AtomicBoolean();
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor() {
                    @Override
                    public ScheduledFuture<?> schedule(
                            Runnable command, long delay, TimeUnit unit) {
                        if (throwNext.compareAndSet(true, false)) {
                            throw new IllegalStateException("simulated scheduler failure");
                        }
                        return super.schedule(command, delay, unit);
                    }
                };
        final ManuallyTriggeredScheduledExecutorService ioExecutor =
                new ManuallyTriggeredScheduledExecutorService();
        final ManualClock clock = new ManualClock();
        final DefaultDelegationTokenManager manager =
                manualTimeManager(
                        hermeticCooldownConfig(Duration.ofMinutes(1)),
                        clock,
                        scheduledExecutor,
                        ioExecutor);
        manager.start();
        manager.reobtainDelegationTokens();
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.triggerAll();

        clock.advanceTime(Duration.ofSeconds(10));
        manager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isEqualTo(50_000L);
        throwNext.set(true);
        assertThatThrownBy(() -> manager.scheduleNextObtainIfRunning(5_000L))
                .isInstanceOf(IllegalStateException.class);

        clock.advanceTime(Duration.ofSeconds(1));
        manager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor))
                .as("failed rescheduling must preserve the last actual obtain start at t=0")
                .isEqualTo(49_000L);
    }

    @ParameterizedTest(name = "previous obtain failed: {0}")
    @ValueSource(booleans = {false, true})
    void queuedObtainServingDemandMustAnchorCooldownAtItsStart(boolean previousObtainFailed)
            throws Exception {
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor();
        final ManuallyTriggeredScheduledExecutorService ioExecutor =
                new ManuallyTriggeredScheduledExecutorService();
        final ManualClock clock = new ManualClock();
        final AtomicInteger obtains = new AtomicInteger();
        final Configuration configuration = hermeticCooldownConfig(Duration.ofMinutes(1));
        configuration.set(DELEGATION_TOKENS_RENEWAL_TIME_RATIO, 1.0);
        final DefaultDelegationTokenManager manager =
                track(
                        new DefaultDelegationTokenManager(
                                configuration,
                                null,
                                scheduledExecutor,
                                ioExecutor,
                                wallClock(clock),
                                clock::relativeTimeMillis) {
                            @Override
                            protected Optional<Long> obtainDelegationTokensAndGetExpiry(
                                    DelegationTokenContainer container) {
                                if (obtains.incrementAndGet() == 2) {
                                    if (previousObtainFailed) {
                                        throw new IllegalStateException("simulated obtain failure");
                                    }
                                    return Optional.of(clock.absoluteTimeMillis() + 10_000L);
                                }
                                return Optional.of(clock.absoluteTimeMillis() + 300_000L);
                            }

                            @Override
                            long calculateNextRetryDelay(Clock ignored) {
                                return 10_000L;
                            }
                        });
        manager.start();
        manager.reobtainDelegationTokens();
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.triggerAll();
        assertThat(obtains).hasValue(2);
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isEqualTo(10_000L);

        // Queue the scheduled/retry worker before demand schedules an obtain for t=60s.
        clock.advanceTime(Duration.ofSeconds(10));
        scheduledExecutor.triggerScheduledTasks();
        manager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isEqualTo(50_000L);
        ioExecutor.triggerAll();
        assertThat(obtains).hasValue(3);
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isEqualTo(300_000L);

        clock.advanceTime(Duration.ofSeconds(1));
        manager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor))
                .as("the queued worker served demand at t=10s, not the planned t=60s")
                .isEqualTo(59_000L);
    }

    @ParameterizedTest(
            name = "overtaking obtain fails: {0}, request timer pending when it begins: {1}")
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void obtainWhichAnotherObtainOvertookMustNotRun(
            boolean overtakingObtainFails, boolean requestTimerPendingWhenObtainBegins)
            throws Exception {
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor();
        final ManuallyTriggeredScheduledExecutorService ioExecutor =
                new ManuallyTriggeredScheduledExecutorService();
        final ManualClock clock = new ManualClock();
        final AtomicInteger obtains = new AtomicInteger();
        final Configuration configuration = hermeticCooldownConfig(Duration.ofSeconds(30));
        configuration.set(DELEGATION_TOKENS_RENEWAL_TIME_RATIO, 1.0);
        final DefaultDelegationTokenManager manager =
                track(
                        new DefaultDelegationTokenManager(
                                configuration,
                                null,
                                scheduledExecutor,
                                ioExecutor,
                                wallClock(clock),
                                clock::relativeTimeMillis) {
                            @Override
                            protected Optional<Long> obtainDelegationTokensAndGetExpiry(
                                    DelegationTokenContainer container) {
                                final int obtain = obtains.incrementAndGet();
                                if (obtain == 2 && requestTimerPendingWhenObtainBegins) {
                                    // The time of the request's timer comes while the obtain
                                    // which serves the request is at the providers.
                                    scheduledExecutor.triggerScheduledTasks();
                                }
                                if (obtain == 2 && overtakingObtainFails) {
                                    throw new IllegalStateException("simulated obtain failure");
                                }
                                // The first tokens live 10s, so the periodic obtain is due at
                                // t=10s. All later ones live 5 minutes.
                                final long validityMillis = obtain == 1 ? 10_000L : 300_000L;
                                return Optional.of(clock.absoluteTimeMillis() + validityMillis);
                            }

                            @Override
                            long calculateNextRetryDelay(Clock ignored) {
                                return 10_000L;
                            }
                        });
        manager.start();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isEqualTo(10_000L);

        // t=10s: the periodic timer fires, its obtain waits in the queue of the IO executor.
        clock.advanceTime(Duration.ofSeconds(10));
        scheduledExecutor.triggerScheduledTasks();
        assertThat(ioExecutor.numQueuedRunnables()).isEqualTo(1);

        // A request arrives while that obtain is queued. Its timer queues a second obtain before
        // the first one begins, or it is still pending when the first one begins.
        manager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isZero();
        if (!requestTimerPendingWhenObtainBegins) {
            scheduledExecutor.triggerScheduledTasks();
            assertThat(ioExecutor.numQueuedRunnables()).isEqualTo(2);
        }

        // The first obtain runs at t=10s and serves the request, or it fails and schedules its
        // retry for t=20s. It retires a timer of the request which is still pending, so that
        // timer queues nothing anymore.
        ioExecutor.trigger();
        assertThat(obtains).hasValue(2);
        assertThat(ioExecutor.numQueuedRunnables())
                .isEqualTo(requestTimerPendingWhenObtainBegins ? 0 : 1);

        // t=11s: the next request waits for the rest of the 30s cooldown, or for the retry which
        // is due before that.
        clock.advanceTime(Duration.ofSeconds(1));
        manager.reobtainDelegationTokens();
        final long expectedDelayMillis = overtakingObtainFails ? 9_000L : 29_000L;
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isEqualTo(expectedDelayMillis);

        if (!requestTimerPendingWhenObtainBegins) {
            // An obtain began after the timer of the second one was created, so the second one
            // has nothing left to do. Running it would serve the request of t=11s one second
            // after the last obtain.
            ioExecutor.trigger();
            assertThat(obtains).hasValue(2);
            assertThat(onlyScheduledDelayMillis(scheduledExecutor))
                    .as("the request keeps its time")
                    .isEqualTo(expectedDelayMillis);
        }

        // The request of t=11s is still pending, its own timer serves it.
        clock.advanceTime(Duration.ofMillis(expectedDelayMillis));
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.trigger();
        assertThat(obtains).hasValue(3);
    }

    @Test
    void requestDuringObtainMustNotTakeOverTheTimerOfAServedRequest() throws Exception {
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor();
        final ManuallyTriggeredScheduledExecutorService ioExecutor =
                new ManuallyTriggeredScheduledExecutorService();
        final ManualClock clock = new ManualClock();
        final AtomicInteger obtains = new AtomicInteger();
        final Configuration configuration = hermeticCooldownConfig(Duration.ofSeconds(30));
        configuration.set(DELEGATION_TOKENS_RENEWAL_TIME_RATIO, 1.0);
        final DefaultDelegationTokenManager manager =
                track(
                        new DefaultDelegationTokenManager(
                                configuration,
                                null,
                                scheduledExecutor,
                                ioExecutor,
                                wallClock(clock),
                                clock::relativeTimeMillis) {
                            @Override
                            protected Optional<Long> obtainDelegationTokensAndGetExpiry(
                                    DelegationTokenContainer container) {
                                final int obtain = obtains.incrementAndGet();
                                if (obtain == 2) {
                                    // t=11s: the next request arrives while this obtain is at
                                    // the providers.
                                    clock.advanceTime(Duration.ofSeconds(1));
                                    reobtainDelegationTokens();
                                }
                                // The first tokens live 10s, so the periodic obtain is due at
                                // t=10s. All later ones live 5 minutes.
                                final long validityMillis = obtain == 1 ? 10_000L : 300_000L;
                                return Optional.of(clock.absoluteTimeMillis() + validityMillis);
                            }
                        });
        manager.start();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isEqualTo(10_000L);

        // t=10s: the periodic timer fires, its obtain waits in the queue of the IO executor.
        clock.advanceTime(Duration.ofSeconds(10));
        scheduledExecutor.triggerScheduledTasks();
        assertThat(ioExecutor.numQueuedRunnables()).isEqualTo(1);

        // A request arrives while that obtain is queued. Its timer is due but does not fire.
        manager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isZero();

        // The queued obtain runs at t=10s and serves the request, so the timer of the request
        // has nothing left to do. The request of t=11s must not take the deadline of that timer
        // for the one of an obtain which is still to come: it waits for the rest of the 30s
        // cooldown.
        ioExecutor.trigger();
        assertThat(obtains).hasValue(2);
        assertThat(ioExecutor.numQueuedRunnables()).isZero();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isEqualTo(29_000L);

        // t=40s: the timer of the second request serves it.
        clock.advanceTime(Duration.ofSeconds(29));
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.trigger();
        assertThat(obtains).hasValue(3);
    }

    @Test
    void delayedReobtainMustAnchorCooldownAtObtainStart() throws Exception {
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor();
        final ManuallyTriggeredScheduledExecutorService ioExecutor =
                new ManuallyTriggeredScheduledExecutorService();
        final ManualClock clock = new ManualClock();
        final DefaultDelegationTokenManager manager =
                manualTimeManager(
                        hermeticCooldownConfig(Duration.ofMinutes(1)),
                        clock,
                        scheduledExecutor,
                        ioExecutor);
        manager.start();
        manager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isZero();
        scheduledExecutor.triggerScheduledTasks();

        // The timer fired immediately, but the IO worker cannot start for two minutes.
        clock.advanceTime(Duration.ofMinutes(2));
        ioExecutor.triggerAll();
        clock.advanceTime(Duration.ofSeconds(1));
        manager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor))
                .as("the cooldown starts when the IO worker begins the obtain")
                .isEqualTo(59_000L);
    }

    @Test
    void reobtainDuringObtainMustUseActualObtainStart() throws Exception {
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor();
        final ManuallyTriggeredScheduledExecutorService ioExecutor =
                new ManuallyTriggeredScheduledExecutorService();
        final ManualClock clock = new ManualClock();
        final AtomicInteger obtains = new AtomicInteger();
        final Configuration configuration = hermeticCooldownConfig(Duration.ofMinutes(1));
        configuration.set(DELEGATION_TOKENS_RENEWAL_TIME_RATIO, 1.0);
        final DefaultDelegationTokenManager manager =
                track(
                        new DefaultDelegationTokenManager(
                                configuration,
                                null,
                                scheduledExecutor,
                                ioExecutor,
                                wallClock(clock),
                                clock::relativeTimeMillis) {
                            @Override
                            protected Optional<Long> obtainDelegationTokensAndGetExpiry(
                                    DelegationTokenContainer container) {
                                if (obtains.incrementAndGet() == 2) {
                                    clock.advanceTime(Duration.ofSeconds(10));
                                    reobtainDelegationTokens();
                                    assertThat(onlyScheduledDelayMillis(scheduledExecutor))
                                            .as(
                                                    "demand during obtain uses the obtain start at t=120s")
                                            .isEqualTo(50_000L);
                                }
                                return Optional.of(clock.absoluteTimeMillis() + 300_000L);
                            }
                        });
        manager.start();
        manager.reobtainDelegationTokens();
        scheduledExecutor.triggerScheduledTasks();

        clock.advanceTime(Duration.ofMinutes(2));
        ioExecutor.triggerAll();
        assertThat(obtains).hasValue(2);
        assertThat(onlyScheduledDelayMillis(scheduledExecutor))
                .as("successful obtain must preserve the earlier pending demand")
                .isEqualTo(50_000L);

        clock.advanceTime(Duration.ofSeconds(50));
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.triggerAll();
        assertThat(obtains).hasValue(3);
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isEqualTo(300_000L);
    }

    @Test
    void scheduledObtainWithoutDemandMustNotMoveCooldownAnchor() throws Exception {
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor();
        final ManuallyTriggeredScheduledExecutorService ioExecutor =
                new ManuallyTriggeredScheduledExecutorService();
        final ManualClock clock = new ManualClock();
        final AtomicInteger obtains = new AtomicInteger();
        final Configuration configuration = hermeticCooldownConfig(Duration.ofMinutes(1));
        configuration.set(DELEGATION_TOKENS_RENEWAL_TIME_RATIO, 1.0);
        final DefaultDelegationTokenManager manager =
                track(
                        new DefaultDelegationTokenManager(
                                configuration,
                                null,
                                scheduledExecutor,
                                ioExecutor,
                                wallClock(clock),
                                clock::relativeTimeMillis) {
                            @Override
                            protected Optional<Long> obtainDelegationTokensAndGetExpiry(
                                    DelegationTokenContainer container) {
                                final long validityMillis =
                                        obtains.incrementAndGet() == 2 ? 10_000L : 300_000L;
                                return Optional.of(clock.absoluteTimeMillis() + validityMillis);
                            }
                        });
        manager.start();
        manager.reobtainDelegationTokens();
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.triggerAll();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isEqualTo(10_000L);

        clock.advanceTime(Duration.ofSeconds(10));
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.triggerAll();
        assertThat(obtains).hasValue(3);

        clock.advanceTime(Duration.ofSeconds(1));
        manager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor))
                .as("an ordinary scheduled obtain must preserve the on-demand anchor at t=0")
                .isEqualTo(49_000L);
    }

    @Test
    void cooldownMustBeImmuneToWallClockJumps() throws Exception {
        final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor();
        final ManuallyTriggeredScheduledExecutorService ioExecutor =
                new ManuallyTriggeredScheduledExecutorService();

        JumpableClock clock = new JumpableClock(1_000_000L);
        DefaultDelegationTokenManager delegationTokenManager =
                manualTimeManager(
                        hermeticCooldownConfig(Duration.ofMillis(60_000)),
                        clock,
                        scheduledExecutor,
                        ioExecutor);

        delegationTokenManager.start();
        delegationTokenManager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor)).isZero();
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.triggerAll();

        // 10s of real time pass, then NTP steps the wall clock back by an hour. The cooldown is
        // a process-local interval, so the next request must still be deferred by the remaining
        // 50s, not by the wall-clock difference.
        clock.advance(Duration.ofSeconds(10));
        clock.jumpWallClock(Duration.ofHours(-1));
        delegationTokenManager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor))
                .as(
                        "The cooldown must be computed on monotonic time: a wall-clock rollback must not extend it")
                .isEqualTo(50_000L);

        // Let the deferred obtain run at its due time (the anchor sits at its execution time).
        clock.advance(Duration.ofSeconds(50));
        scheduledExecutor.triggerScheduledTasks();
        ioExecutor.triggerAll();

        // 10s later the wall clock jumps two hours forward. Under wall-clock math that would
        // zero the remaining cooldown. The monotonic cooldown must still defer by 50s.
        clock.advance(Duration.ofSeconds(10));
        clock.jumpWallClock(Duration.ofHours(2));
        delegationTokenManager.reobtainDelegationTokens();
        assertThat(onlyScheduledDelayMillis(scheduledExecutor))
                .as(
                        "The cooldown must be computed on monotonic time: a wall-clock jump forward must not bypass it")
                .isEqualTo(50_000L);
    }

    @Test
    void everyProviderGetsItsOwnCopyOfTheJobConfiguration() throws Exception {
        // The caller's configuration object is the live job configuration (the ExecutionPlan's),
        // which reaches the manager by reference over local RPC. Providers are plugin code, so
        // each of them gets a copy of its own: an option which a provider sets must reach
        // neither the job configuration of the runtime nor another provider. The copies are
        // shallow, so the values are still shared.
        final TestingDelegationTokenProvider first =
                TestingDelegationTokenProvider.withoutExpiry("a")
                        .onRegisterJob(
                                (jobId, jobConfiguration) ->
                                        jobConfiguration.setString("set.by.a", "true"));
        final TestingDelegationTokenProvider second =
                TestingDelegationTokenProvider.withoutExpiry("b")
                        .onRegisterJob(
                                (jobId, jobConfiguration) ->
                                        jobConfiguration.setString("set.by.b", "true"));
        final Configuration callerConfiguration = new Configuration();
        callerConfiguration.setString("job.key", "job.value");
        final JobID jobId = JobID.generate();

        manager(first, second).registerJob(jobId, callerConfiguration);

        assertThat(first.registeredJobConfiguration(jobId).toMap())
                .containsEntry("job.key", "job.value")
                .containsOnlyKeys("job.key", "set.by.a");
        assertThat(second.registeredJobConfiguration(jobId).toMap())
                .containsEntry("job.key", "job.value")
                .containsOnlyKeys("job.key", "set.by.b");
        assertThat(callerConfiguration.toMap())
                .as("an option which a provider sets must not reach the caller's configuration")
                .containsOnlyKeys("job.key");
    }

    private static final class SchedulingRejectionTestContext implements AutoCloseable {
        private static final long RETRY_DELAY_MILLIS = 1000L;
        private static final long OBTAIN_DELAY_MILLIS = 10_000L;

        private final ManualClock clock = new ManualClock();
        private final AtomicInteger obtains = new AtomicInteger();
        private final List<CompletableFuture<Void>> schedulingRetries = new ArrayList<>();
        private final ManuallyTriggeredScheduledExecutor retryExecutor =
                new ManuallyTriggeredScheduledExecutor();
        private boolean rejectScheduling;
        private boolean rejectIoExecution;
        private boolean ioShutdown;
        private Runnable beforeIoRejection = () -> {};
        private final ManuallyTriggeredScheduledExecutor scheduledExecutor =
                new ManuallyTriggeredScheduledExecutor() {
                    @Override
                    public ScheduledFuture<?> schedule(
                            Runnable command, long delay, TimeUnit unit) {
                        if (rejectScheduling) {
                            throw new RejectedExecutionException("scheduler is saturated");
                        }
                        return super.schedule(command, delay, unit);
                    }
                };
        private final ManuallyTriggeredScheduledExecutorService ioExecutor =
                new ManuallyTriggeredScheduledExecutorService() {
                    @Override
                    public void execute(Runnable command) {
                        if (rejectIoExecution || ioShutdown) {
                            beforeIoRejection.run();
                            throw new RejectedExecutionException("IO executor is saturated");
                        }
                        super.execute(command);
                    }

                    @Override
                    public boolean isShutdown() {
                        return ioShutdown;
                    }
                };
        private final DefaultDelegationTokenManager manager;

        private SchedulingRejectionTestContext(boolean periodic) {
            this(periodic, Duration.ofMillis(RETRY_DELAY_MILLIS));
        }

        private SchedulingRejectionTestContext(boolean periodic, Duration retryBackoff) {
            this(periodic, retryBackoff, Duration.ZERO);
        }

        private SchedulingRejectionTestContext(
                boolean periodic, Duration retryBackoff, Duration cooldown) {
            final Configuration configuration = hermeticCooldownConfig(cooldown);
            configuration.set(DELEGATION_TOKENS_RENEWAL_RETRY_INITIAL_BACKOFF, retryBackoff);
            configuration.set(DELEGATION_TOKENS_RENEWAL_TIME_RATIO, 1.0);
            manager =
                    new DefaultDelegationTokenManager(
                            configuration,
                            null,
                            scheduledExecutor,
                            ioExecutor,
                            wallClock(clock),
                            clock::relativeTimeMillis) {
                        @Override
                        protected Optional<Long> obtainDelegationTokensAndGetExpiry(
                                DelegationTokenContainer container) {
                            obtains.incrementAndGet();
                            return periodic
                                    ? Optional.of(clock.absoluteTimeMillis() + OBTAIN_DELAY_MILLIS)
                                    : Optional.empty();
                        }

                        @Override
                        void completeSchedulingRetry(
                                CompletableFuture<Void> retryFuture, long delayMillis) {
                            schedulingRetries.add(retryFuture);
                            retryExecutor.schedule(
                                    () -> retryFuture.complete(null),
                                    delayMillis,
                                    TimeUnit.MILLISECONDS);
                        }
                    };
        }

        @Override
        public void close() {
            manager.stop();
        }
    }

    /**
     * Configuration for cooldown-scheduling tests: sets the cooldown and disables all providers
     * that could fail the obtain (hadoopfs/hbase need a real Hadoop setup, and the throw provider
     * fails on demand). A failed obtain schedules a jittered retry, and the bring-forward clamp
     * would coalesce the on-demand request into that retry instead of deferring by the cooldown,
     * making delay assertions nondeterministic.
     */
    private static Configuration hermeticCooldownConfig(Duration cooldown) {
        Configuration configuration = disabled("hadoopfs", "hbase", "throw");
        configuration.set(DELEGATION_TOKENS_REOBTAIN_COOLDOWN, cooldown);
        return configuration;
    }

    private static long onlyScheduledDelayMillis(
            ManuallyTriggeredScheduledExecutor scheduledExecutor) {
        Collection<ScheduledFuture<?>> tasks = scheduledExecutor.getActiveScheduledTasks();
        assertThat(tasks).hasSize(1);
        return tasks.iterator().next().getDelay(TimeUnit.MILLISECONDS);
    }

    /** The wall-clock time of a Flink clock as the {@link Clock} the manager reads it from. */
    private static Clock wallClock(org.apache.flink.util.clock.Clock clock) {
        return new Clock() {
            @Override
            public long millis() {
                return clock.absoluteTimeMillis();
            }

            @Override
            public Instant instant() {
                return ofEpochMilli(millis());
            }

            @Override
            public ZoneId getZone() {
                return ZoneId.systemDefault();
            }

            @Override
            public Clock withZone(ZoneId zone) {
                throw new UnsupportedOperationException();
            }
        };
    }

    /**
     * A clock whose absolute (wall) time can jump independently of its relative (monotonic) time,
     * simulating an NTP step or a manual clock adjustment. {@link ManualClock} cannot express this:
     * it drives both flavors from one counter.
     */
    private static final class JumpableClock extends org.apache.flink.util.clock.Clock {
        private final AtomicLong absoluteMillis;
        private final AtomicLong relativeNanos = new AtomicLong();

        JumpableClock(long absoluteMillis) {
            this.absoluteMillis = new AtomicLong(absoluteMillis);
        }

        @Override
        public long absoluteTimeMillis() {
            return absoluteMillis.get();
        }

        @Override
        public long relativeTimeMillis() {
            return relativeNanos.get() / 1_000_000L;
        }

        @Override
        public long relativeTimeNanos() {
            return relativeNanos.get();
        }

        void advance(Duration duration) {
            absoluteMillis.addAndGet(duration.toMillis());
            relativeNanos.addAndGet(duration.toNanos());
        }

        /** Steps the wall clock only; relative time is unaffected, like a real NTP step. */
        void jumpWallClock(Duration duration) {
            absoluteMillis.addAndGet(duration.toMillis());
        }
    }

    /** Disables the providers and receivers which the service loader finds, by service name. */
    private static Configuration disabled(String... serviceNames) {
        final Configuration configuration = new Configuration();
        for (String serviceName : serviceNames) {
            configuration.set(
                    getBooleanConfigOption(CONFIG_PREFIX + "." + serviceName + ".enabled"), false);
        }
        return configuration;
    }

    /** A manager with exactly these providers, each with a receiver of its own. */
    private static void waitUntil(SupplierWithException<Boolean, Exception> condition)
            throws Exception {
        CommonTestUtils.waitUntilCondition(
                condition, WAIT_INTERVAL_MILLIS, (int) (TIMEOUT.toMillis() / WAIT_INTERVAL_MILLIS));
    }

    private DefaultDelegationTokenManager manager(TestingDelegationTokenProvider... providers) {
        return manager(null, null, providers);
    }

    /** Like {@link #manager(TestingDelegationTokenProvider...)}, with executors to start it. */
    private DefaultDelegationTokenManager startableManager(
            TestingDelegationTokenProvider... providers) {
        return manager(
                new ManuallyTriggeredScheduledExecutor(),
                new ManuallyTriggeredScheduledExecutorService(),
                providers);
    }

    private DefaultDelegationTokenManager manager(
            @Nullable ScheduledExecutor scheduledExecutor,
            @Nullable ExecutorService ioExecutor,
            TestingDelegationTokenProvider... providers) {
        final List<DelegationTokenProvider> providerList = List.of(providers);
        final List<DelegationTokenReceiver> receivers =
                providerList.stream()
                        .map(provider -> new TestingDelegationTokenReceiver(provider.serviceName()))
                        .collect(Collectors.toList());
        return track(
                new DefaultDelegationTokenManager(
                        disabled("hadoopfs", "hbase", "test", "throw"),
                        pluginManager(providerList, receivers),
                        scheduledExecutor,
                        ioExecutor));
    }

    /** A manager whose time, wall-clock and monotonic, is the one of the given clock. */
    private DefaultDelegationTokenManager manualTimeManager(
            Configuration configuration,
            org.apache.flink.util.clock.Clock clock,
            ScheduledExecutor scheduledExecutor,
            ExecutorService ioExecutor) {
        return track(
                new DefaultDelegationTokenManager(
                        configuration,
                        null,
                        scheduledExecutor,
                        ioExecutor,
                        wallClock(clock),
                        clock::relativeTimeMillis));
    }

    /** The manager is stopped when the test ends. */
    private DefaultDelegationTokenManager track(DefaultDelegationTokenManager manager) {
        managers.add(manager);
        return manager;
    }

    private static PluginManager pluginManager(
            List<DelegationTokenProvider> providers, List<DelegationTokenReceiver> receivers) {
        final Map<Class<?>, Iterator<?>> plugins = new HashMap<>();
        plugins.put(DelegationTokenProvider.class, providers.iterator());
        plugins.put(DelegationTokenReceiver.class, receivers.iterator());
        return new TestingPluginManager(plugins);
    }
}
