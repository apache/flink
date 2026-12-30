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

package org.apache.flink.connector.base.source.reader.fetcher;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.JobInfo;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.SourceReaderBase;
import org.apache.flink.connector.base.source.reader.SourceReaderOptions;
import org.apache.flink.connector.base.source.reader.splitreader.SplitReader;
import org.apache.flink.connector.base.source.reader.synchronization.FutureCompletingBlockingQueue;
import org.apache.flink.util.MdcUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.apache.flink.configuration.PipelineOptions.ALLOW_UNALIGNED_SOURCE_SPLITS;

/**
 * A class responsible for starting the {@link SplitFetcher} and manage the life cycles of them.
 * This class works with the {@link SourceReaderBase}.
 *
 * <p>The split fetcher manager could be used to support different threading models by implementing
 * the {@link #addSplits(List)} method differently. For example, a single thread split fetcher
 * manager would only start a single fetcher and assign all the splits to it. A one-thread-per-split
 * fetcher may spawn a new thread every time a new split is assigned.
 */
@PublicEvolving
public abstract class SplitFetcherManager<E, SplitT extends SourceSplit> {
    private static final Logger LOG = LoggerFactory.getLogger(SplitFetcherManager.class);
    static final String THREAD_NAME_PREFIX = "Source Data Fetcher for ";

    private final Consumer<Throwable> errorHandler;

    /** An atomic integer to generate monotonically increasing fetcher ids. */
    private final AtomicInteger fetcherIdGenerator;

    /** A supplier to provide split readers. */
    private final Supplier<SplitReader<E, SplitT>> splitReaderFactory;

    /** Uncaught exception in the split fetchers. */
    private final AtomicReference<Throwable> uncaughtFetcherException;

    /** The element queue that the split fetchers will put elements into. */
    private final FutureCompletingBlockingQueue<RecordsWithSplitIds<E>> elementsQueue;

    /** A map keeping track of all the split fetchers. */
    protected final Map<Integer, SplitFetcher<E, SplitT>> fetchers;

    /**
     * To Track the total number of fetcher threads that needs to be cleaned up when the
     * SplitFetcherManager shuts down. It is different from the fetchers Map as the map only
     * contains alive fetchers, but not shutting down fetchers.
     */
    private final AtomicInteger fetchersToShutDown;

    /**
     * An executor service with two threads. One for the fetcher and one for the future completing
     * thread.
     */
    private final ExecutorService executors;

    /** Indicating the split fetcher manager has closed or not. */
    private volatile boolean closed;

    /**
     * Hook for handling finished splits in {@link SplitFetcher}, usually used for testing split
     * finishing behavior of {@link SplitFetcher} and {@link SplitReader}.
     */
    private final Consumer<Collection<String>> splitFinishedHook;

    private final boolean allowUnalignedSourceSplits;

    /**
     * Create a split fetcher manager.
     *
     * @param splitReaderFactory a supplier that could be used to create split readers.
     * @param configuration the configuration of this fetcher manager.
     */
    public SplitFetcherManager(
            Supplier<SplitReader<E, SplitT>> splitReaderFactory, Configuration configuration) {
        this(splitReaderFactory, configuration, (ignore) -> {});
    }

    /**
     * Create a split fetcher manager.
     *
     * @param splitReaderFactory a supplier that could be used to create split readers.
     * @param configuration the configuration of this fetcher manager.
     * @param splitFinishedHook Hook for handling finished splits in split fetchers.
     */
    public SplitFetcherManager(
            Supplier<SplitReader<E, SplitT>> splitReaderFactory,
            Configuration configuration,
            Consumer<Collection<String>> splitFinishedHook) {
        this(splitReaderFactory, configuration, splitFinishedHook, null);
    }

    /**
     * Create a split fetcher manager.
     *
     * @param splitReaderFactory a supplier that could be used to create split readers.
     * @param configuration the configuration of this fetcher manager.
     * @param splitFinishedHook Hook for handling finished splits in split fetchers.
     * @param jobInfo the job this fetcher manager belongs to, or {@code null} if unknown. When
     *     provided, fetcher threads carry the job id in their MDC ({@value MdcUtils#JOB_ID}) and
     *     thread names, making their logs and thread dumps attributable to the job.
     */
    public SplitFetcherManager(
            Supplier<SplitReader<E, SplitT>> splitReaderFactory,
            Configuration configuration,
            Consumer<Collection<String>> splitFinishedHook,
            @Nullable JobInfo jobInfo) {
        this.elementsQueue =
                new FutureCompletingBlockingQueue<>(
                        configuration.get(SourceReaderOptions.ELEMENT_QUEUE_CAPACITY));
        this.errorHandler =
                new Consumer<Throwable>() {
                    @Override
                    public void accept(Throwable t) {
                        LOG.error("Received uncaught exception.", t);
                        if (!uncaughtFetcherException.compareAndSet(null, t)) {
                            // Add the exception to the exception list.
                            uncaughtFetcherException.get().addSuppressed(t);
                        }
                        // Wake up the main thread to let it know the exception.
                        elementsQueue.notifyAvailable();
                    }
                };
        this.splitReaderFactory = splitReaderFactory;
        this.splitFinishedHook = splitFinishedHook;
        this.uncaughtFetcherException = new AtomicReference<>(null);
        this.fetcherIdGenerator = new AtomicInteger(0);
        this.fetchers = new ConcurrentHashMap<>();
        this.allowUnalignedSourceSplits = configuration.get(ALLOW_UNALIGNED_SOURCE_SPLITS);
        this.fetchersToShutDown = new AtomicInteger(0);

        // Create the executor with a thread factory that fails the source reader if one of
        // the fetcher thread exits abnormally.
        final String taskThreadName = Thread.currentThread().getName();
        final String fetcherThreadName = createFetcherThreadName(taskThreadName, jobInfo);
        if (jobInfo != null) {
            // MDC is thread-local and not inherited, so seed the job id into each pool thread.
            final Map<String, String> jobMdcContext = MdcUtils.asContextData(jobInfo.getJobId());
            this.executors =
                    Executors.newCachedThreadPool(
                            r ->
                                    new Thread(
                                            MdcUtils.wrapRunnable(jobMdcContext, r),
                                            fetcherThreadName));
        } else {
            this.executors = Executors.newCachedThreadPool(r -> new Thread(r, fetcherThreadName));
        }
        this.closed = false;
    }

    /**
     * Builds the name shared by all fetcher threads of this manager. When the job is known, a
     * {@link MdcUtils#jobThreadNameSuffix(JobInfo) job suffix} is appended so fetcher threads of
     * different jobs are distinguishable on a shared TaskManager.
     */
    private static String createFetcherThreadName(
            String taskThreadName, @Nullable JobInfo jobInfo) {
        if (jobInfo == null) {
            return THREAD_NAME_PREFIX + taskThreadName;
        }
        return THREAD_NAME_PREFIX + taskThreadName + MdcUtils.jobThreadNameSuffix(jobInfo);
    }

    public abstract void addSplits(List<SplitT> splitsToAdd);

    public abstract void removeSplits(List<SplitT> splitsToRemove);

    public void pauseOrResumeSplits(
            Collection<String> splitIdsToPause, Collection<String> splitIdsToResume) {
        for (SplitFetcher<E, SplitT> fetcher : fetchers.values()) {
            Map<String, SplitT> idToSplit = fetcher.assignedSplits();
            List<SplitT> splitsToPause = lookupInAssignment(splitIdsToPause, idToSplit);
            List<SplitT> splitsToResume = lookupInAssignment(splitIdsToResume, idToSplit);
            if (!splitsToPause.isEmpty() || !splitsToResume.isEmpty()) {
                fetcher.pauseOrResumeSplits(splitsToPause, splitsToResume);
            }
        }
    }

    private List<SplitT> lookupInAssignment(
            Collection<String> splitIds, Map<String, SplitT> assignment) {
        List<SplitT> splits = new ArrayList<>();
        for (String s : splitIds) {
            SplitT split = assignment.get(s);
            if (split != null) {
                splits.add(split);
            }
        }
        return splits;
    }

    protected void startFetcher(SplitFetcher<E, SplitT> fetcher) {
        executors.submit(fetcher);
    }

    /**
     * Synchronize method to ensure no fetcher is created after the split fetcher manager has
     * closed.
     *
     * @return the created split fetcher.
     * @throws IllegalStateException if the split fetcher manager has closed.
     */
    protected synchronized SplitFetcher<E, SplitT> createSplitFetcher() {
        if (closed) {
            throw new IllegalStateException("The split fetcher manager has closed.");
        }
        // Create SplitReader.
        SplitReader<E, SplitT> splitReader = splitReaderFactory.get();

        int fetcherId = fetcherIdGenerator.getAndIncrement();
        fetchersToShutDown.incrementAndGet();
        SplitFetcher<E, SplitT> splitFetcher =
                new SplitFetcher<>(
                        fetcherId,
                        elementsQueue,
                        splitReader,
                        errorHandler,
                        () -> {
                            fetchers.remove(fetcherId);
                            elementsQueue.releaseProducer(fetcherId);
                            fetchersToShutDown.decrementAndGet();
                            // We need this to synchronize status of fetchers to concurrent partners
                            // as
                            // ConcurrentHashMap's aggregate status methods including size, isEmpty,
                            // and
                            // containsValue are not designed for program control.
                            elementsQueue.notifyAvailable();
                        },
                        this.splitFinishedHook,
                        allowUnalignedSourceSplits);
        fetchers.put(fetcherId, splitFetcher);
        return splitFetcher;
    }

    /**
     * Check and shutdown the fetchers that have completed their work.
     *
     * @return true if all the fetchers have completed the work, false otherwise.
     */
    public boolean maybeShutdownFinishedFetchers() {
        Iterator<Map.Entry<Integer, SplitFetcher<E, SplitT>>> iter = fetchers.entrySet().iterator();
        while (iter.hasNext()) {
            Map.Entry<Integer, SplitFetcher<E, SplitT>> entry = iter.next();
            SplitFetcher<E, SplitT> fetcher = entry.getValue();
            if (fetcher.isIdle()) {
                LOG.info("Closing splitFetcher {} because it is idle.", entry.getKey());
                fetcher.shutdown(true);
                iter.remove();
            }
        }
        return fetchers.isEmpty();
    }

    /**
     * Check and shut down finished fetchers when the source has declared that no more splits will
     * be assigned. Fetcher managers can use this signal to retain reusable resources while the
     * source may still receive additional splits.
     *
     * <p>The default implementation preserves the historical behavior. Managers that can reuse an
     * idle fetcher may override this method to defer shutting it down until no more splits are
     * expected.
     *
     * @param noMoreSplitsAssignment whether the source has declared that no more splits will be
     *     assigned
     * @return true if all fetchers have completed the work, false otherwise
     */
    public boolean maybeShutdownFinishedFetchers(boolean noMoreSplitsAssignment) {
        return maybeShutdownFinishedFetchers();
    }

    /**
     * Return the queue contains data produced by split fetchers.This method is Internal and only
     * used in {@link SourceReaderBase}.
     */
    @Internal
    public FutureCompletingBlockingQueue<RecordsWithSplitIds<E>> getQueue() {
        return elementsQueue;
    }

    /**
     * Close the split fetcher manager.
     *
     * @param timeoutMs the max time in milliseconds to wait.
     * @throws Exception when failed to close the split fetcher manager.
     */
    public synchronized void close(long timeoutMs) throws Exception {
        final long startTime = System.currentTimeMillis();
        closed = true;
        fetchers.values().forEach(SplitFetcher::shutdown);
        // Actively drain the element queue in case there are previously shutting down
        // fetcher threads blocking on putting batches into the element queue.
        executors.submit(
                () -> {
                    long timeElapsed = System.currentTimeMillis() - startTime;
                    while (fetchersToShutDown.get() > 0 && timeElapsed < timeoutMs) {
                        try {
                            elementsQueue
                                    .getAvailabilityFuture()
                                    .thenRun(() -> elementsQueue.poll().recycle())
                                    .get(timeoutMs - timeElapsed, TimeUnit.MILLISECONDS);
                        } catch (ExecutionException ee) {
                            // Ignore the exception and continue.
                        } catch (Exception e) {
                            LOG.warn(
                                    "Received exception when waiting for the fetchers to "
                                            + "shutdown.",
                                    e);
                            break;
                        }
                        timeElapsed = System.currentTimeMillis() - startTime;
                    }
                });
        executors.shutdown();
        long timeElapsed = System.currentTimeMillis() - startTime;
        if (!executors.awaitTermination(timeoutMs - timeElapsed, TimeUnit.MILLISECONDS)) {
            LOG.warn(
                    "Failed to close the split fetchers in {} ms. There are still {} split fetchers running",
                    timeoutMs,
                    fetchersToShutDown.get());
        }
    }

    public void checkErrors() {
        if (uncaughtFetcherException.get() != null) {
            throw new RuntimeException(
                    "One or more fetchers have encountered exception",
                    uncaughtFetcherException.get());
        }
    }

    // -----------------------

    @VisibleForTesting
    public int getNumAliveFetchers() {
        return fetchers.size();
    }
}
