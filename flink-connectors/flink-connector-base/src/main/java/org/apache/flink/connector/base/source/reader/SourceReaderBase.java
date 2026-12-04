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

package org.apache.flink.connector.base.source.reader;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.api.connector.source.util.ratelimit.DynamicRateLimiter;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiter;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.api.connector.source.util.ratelimit.SupportsDynamicRateLimit;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.source.reader.fetcher.SplitFetcherManager;
import org.apache.flink.connector.base.source.reader.splitreader.SplitReader;
import org.apache.flink.connector.base.source.reader.synchronization.FutureCompletingBlockingQueue;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.groups.OperatorIOMetricGroup;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

import static org.apache.flink.util.Preconditions.checkState;

/**
 * An abstract implementation of {@link SourceReader} which provides some synchronization between
 * the mail box main thread and the SourceReader internal threads. This class allows user to just
 * provide a {@link SplitReader} and snapshot the split state.
 *
 * <p>This implementation provides the following metrics out of the box:
 *
 * <ul>
 *   <li>{@link OperatorIOMetricGroup#getNumRecordsInCounter()}
 * </ul>
 *
 * @param <E> The rich element type that contains information for split state update or timestamp
 *     extraction.
 * @param <T> The final element type to emit.
 * @param <SplitT> the immutable split type.
 * @param <SplitStateT> the mutable type of split state.
 */
@PublicEvolving
public abstract class SourceReaderBase<E, T, SplitT extends SourceSplit, SplitStateT>
        implements SourceReader<T, SplitT>, SupportsDynamicRateLimit {
    private static final Logger LOG = LoggerFactory.getLogger(SourceReaderBase.class);

    /** A queue to buffer the elements fetched by the fetcher thread. */
    private final FutureCompletingBlockingQueue<RecordsWithSplitIds<E>> elementsQueue;

    /** The state of the splits. */
    private final Map<String, SplitContext<T, SplitStateT>> splitStates;

    /** The record emitter to handle the records read by the SplitReaders. */
    protected final RecordEmitter<E, T, SplitStateT> recordEmitter;

    /** The split fetcher manager to run split fetchers. */
    protected final SplitFetcherManager<E, SplitT> splitFetcherManager;

    /** The configuration for the reader. */
    protected final SourceReaderOptions options;

    /** The raw configurations that may be used by subclasses. */
    protected final Configuration config;

    private final Counter numRecordsInCounter;

    /** The context of this source reader. */
    protected SourceReaderContext context;

    /** The latest fetched batch of records-by-split from the split reader. */
    @Nullable private RecordsWithSplitIds<E> currentFetch;

    @Nullable private SplitContext<T, SplitStateT> currentSplitContext;
    @Nullable private SourceOutput<T> currentSplitOutput;

    /** Indicating whether the SourceReader will be assigned more splits or not. */
    private boolean noMoreSplitsAssignment;

    @Nullable protected final RecordEvaluator<T> eofRecordEvaluator;

    /** Indicating whether the SourceReader supports rate limiting or not. */
    private final boolean rateLimitingEnabled;

    /** The {@link RateLimiter} uses for rate limiting. */
    @Nullable private final RateLimiter<SplitT> rateLimiter;

    /** Future that tracks the result of acquiring permission from {@link #rateLimiter}. */
    @Nullable private CompletableFuture<Void> rateLimitPermissionFuture;

    private boolean warnedAboutStaticRateLimiter;

    /**
     * Name of the gauge reporting the rate limit (records per second) currently applied to this
     * subtask. Only registered when a rate limiter is configured; NaN if the rate is unknown.
     */
    @VisibleForTesting static final String CURRENT_RATE_LIMIT_METRIC = "currentRateLimit";

    /**
     * The primary constructor for the source reader.
     *
     * <p>The reader will use a handover queue sized as configured via {@link
     * SourceReaderOptions#ELEMENT_QUEUE_CAPACITY}.
     */
    public SourceReaderBase(
            SplitFetcherManager<E, SplitT> splitFetcherManager,
            RecordEmitter<E, T, SplitStateT> recordEmitter,
            Configuration config,
            SourceReaderContext context) {
        this(splitFetcherManager, recordEmitter, null, config, context, null);
    }

    public SourceReaderBase(
            SplitFetcherManager<E, SplitT> splitFetcherManager,
            RecordEmitter<E, T, SplitStateT> recordEmitter,
            @Nullable RecordEvaluator<T> eofRecordEvaluator,
            Configuration config,
            SourceReaderContext context) {
        this(splitFetcherManager, recordEmitter, eofRecordEvaluator, config, context, null);
    }

    public SourceReaderBase(
            SplitFetcherManager<E, SplitT> splitFetcherManager,
            RecordEmitter<E, T, SplitStateT> recordEmitter,
            @Nullable RecordEvaluator<T> eofRecordEvaluator,
            Configuration config,
            SourceReaderContext context,
            @Nullable RateLimiterStrategy<SplitT> rateLimiterStrategy) {
        this.elementsQueue = splitFetcherManager.getQueue();
        this.splitFetcherManager = splitFetcherManager;
        this.recordEmitter = recordEmitter;
        this.splitStates = new HashMap<>();
        this.options = new SourceReaderOptions(config);
        this.config = config;
        this.context = context;
        this.noMoreSplitsAssignment = false;
        this.eofRecordEvaluator = eofRecordEvaluator;
        this.rateLimitingEnabled = rateLimiterStrategy != null;
        numRecordsInCounter = context.metricGroup().getIOMetricGroup().getNumRecordsInCounter();

        rateLimiter =
                rateLimitingEnabled
                        ? rateLimiterStrategy.createRateLimiter(context.currentParallelism())
                        : null;
        LOG.info(
                "Rate limiting of SourceReader is {}",
                rateLimitingEnabled ? "enabled" : "disabled");
        if (rateLimitingEnabled) {
            context.metricGroup().gauge(CURRENT_RATE_LIMIT_METRIC, this::getTargetRate);
        }
        rateLimitPermissionFuture = CompletableFuture.completedFuture(null);
    }

    @Override
    public void start() {}

    @Override
    public InputStatus pollNext(ReaderOutput<T> output) throws Exception {
        // make sure we have a fetch we are working on, or move to the next
        RecordsWithSplitIds<E> recordsWithSplitId = this.currentFetch;
        if (recordsWithSplitId == null) {
            recordsWithSplitId = getNextFetch(output);
            if (recordsWithSplitId == null) {
                return trace(finishedOrAvailableLater());
            }
        }
        if (rateLimitingEnabled) {
            return pollNextWithRateLimiting(recordsWithSplitId, output);
        } else {
            return pollNextWithoutRateLimiting(recordsWithSplitId, output);
        }
    }

    private InputStatus pollNextWithoutRateLimiting(
            RecordsWithSplitIds<E> recordsWithSplitId, ReaderOutput<T> output) throws Exception {
        // we need to loop here, in case we may have to go across splits
        while (true) {
            // Process one record.
            final E record = recordsWithSplitId.nextRecordFromSplit();
            if (record != null) {
                // emit the record.
                numRecordsInCounter.inc(1);
                recordEmitter.emitRecord(record, currentSplitOutput, currentSplitContext.state);
                LOG.trace("Emitted record: {}", record);
                // We always emit MORE_AVAILABLE here, even though we do not strictly know whether
                // more is available. If nothing more is available, the next invocation will find
                // this out and return the correct status.
                // That means we emit the occasional 'false positive' for availability, but this
                // saves us doing checks for every record. Ultimately, this is cheaper.
                return trace(InputStatus.MORE_AVAILABLE);
            } else if (!moveToNextSplit(recordsWithSplitId, output)) {
                // The fetch is done and we just discovered that and have not emitted anything, yet.
                // We need to move to the next fetch. As a shortcut, we call pollNext() here again,
                // rather than emitting nothing and waiting for the caller to call us again.
                return pollNext(output);
            }
        }
    }

    private InputStatus pollNextWithRateLimiting(
            RecordsWithSplitIds<E> recordsWithSplitId, ReaderOutput<T> output) throws Exception {
        // make sure we have a fetch we are working on, or move to the next
        while (true) {
            // Check if the previous record count reached the limit of rateLimiter.
            if (!rateLimitPermissionFuture.isDone()) {
                // isAvailable() returns the permit future, so the task waits for the permit
                // instead of polling again at once.
                return trace(InputStatus.NOTHING_AVAILABLE);
            }
            // Process one record.
            final E record = recordsWithSplitId.nextRecordFromSplit();
            if (record != null) {
                // emit the record.
                numRecordsInCounter.inc(1);
                recordEmitter.emitRecord(record, currentSplitOutput, currentSplitContext.state);
                LOG.trace("Emitted record: {}", record);
                RateLimitingSourceOutputWrapper<T> rateLimitingSourceOutputWrapper =
                        (RateLimitingSourceOutputWrapper<T>) currentSplitOutput;
                if (rateLimitingSourceOutputWrapper.getRecordsOfCurrentWindow() > 0) {
                    // Acquire permit from rateLimiter.
                    rateLimitPermissionFuture =
                            rateLimiter
                                    .acquire(
                                            rateLimitingSourceOutputWrapper
                                                    .getRecordsOfCurrentWindow())
                                    .toCompletableFuture();
                }
                rateLimitingSourceOutputWrapper.resetWindowRecordCount();

                // We always emit MORE_AVAILABLE here, even though we do not strictly know whether
                // more is available. If nothing more is available, the next invocation will find
                // this out and return the correct status.
                // That means we emit the occasional 'false positive' for availability, but this
                // saves us doing checks for every record. Ultimately, this is cheaper.
                return trace(InputStatus.MORE_AVAILABLE);
            } else if (!moveToNextSplit(recordsWithSplitId, output)) {
                // The fetch is done and we just discovered that and have not emitted anything, yet.
                // We need to move to the next fetch. As a shortcut, we call pollNext() here again,
                // rather than emitting nothing and waiting for the caller to call us again.
                return pollNext(output);
            }
        }
    }

    private InputStatus trace(InputStatus status) {
        LOG.trace("Source reader status: {}", status);
        return status;
    }

    @Nullable
    private RecordsWithSplitIds<E> getNextFetch(final ReaderOutput<T> output) {
        splitFetcherManager.checkErrors();

        LOG.trace("Getting next source data batch from queue");
        final RecordsWithSplitIds<E> recordsWithSplitId = elementsQueue.poll();
        if (recordsWithSplitId == null || !moveToNextSplit(recordsWithSplitId, output)) {
            // A fetcher may have failed after the check above, and the empty poll() may have
            // consumed its wake-up. Check again, so the failure is not lost.
            splitFetcherManager.checkErrors();
            // No element available, set to available later if needed.
            return null;
        }

        currentFetch = recordsWithSplitId;
        return recordsWithSplitId;
    }

    private void finishCurrentFetch(
            final RecordsWithSplitIds<E> fetch, final ReaderOutput<T> output) {
        currentFetch = null;
        currentSplitContext = null;
        currentSplitOutput = null;

        final Set<String> finishedSplits = fetch.finishedSplits();
        if (!finishedSplits.isEmpty()) {
            LOG.info("Finished reading split(s) {}", finishedSplits);
            Map<String, SplitStateT> stateOfFinishedSplits = new HashMap<>();
            for (String finishedSplitId : finishedSplits) {
                stateOfFinishedSplits.put(
                        finishedSplitId, splitStates.remove(finishedSplitId).state);
                output.releaseOutputForSplit(finishedSplitId);
            }
            onSplitFinished(stateOfFinishedSplits);
        }

        fetch.recycle();
    }

    private boolean moveToNextSplit(
            RecordsWithSplitIds<E> recordsWithSplitIds, ReaderOutput<T> output) {
        final String nextSplitId = recordsWithSplitIds.nextSplit();
        if (nextSplitId == null) {
            LOG.trace("Current fetch is finished.");
            finishCurrentFetch(recordsWithSplitIds, output);
            return false;
        }

        currentSplitContext = splitStates.get(nextSplitId);
        checkState(currentSplitContext != null, "Have records for a split that was not registered");

        Function<T, Boolean> eofRecordHandler = null;
        if (eofRecordEvaluator != null) {
            eofRecordHandler =
                    record -> {
                        if (!eofRecordEvaluator.isEndOfStream(record)) {
                            return false;
                        }
                        SplitT split =
                                toSplitType(currentSplitContext.splitId, currentSplitContext.state);
                        splitFetcherManager.removeSplits(Collections.singletonList(split));
                        return true;
                    };
        }
        if (rateLimitingEnabled) {
            rateLimiter.notifyAddingSplit(
                    this.toSplitType(
                            this.currentSplitContext.splitId, this.currentSplitContext.state));
        }
        currentSplitOutput =
                currentSplitContext.getOrCreateSplitOutput(
                        output, eofRecordHandler, rateLimitingEnabled);
        LOG.trace("Emitting records from fetch for split {}", nextSplitId);
        return true;
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
        if (!rateLimitPermissionFuture.isDone()) {
            return rateLimitPermissionFuture;
        }
        return currentFetch != null
                ? FutureCompletingBlockingQueue.AVAILABLE
                : elementsQueue.getAvailabilityFuture();
    }

    @Override
    public List<SplitT> snapshotState(long checkpointId) {
        List<SplitT> splits = new ArrayList<>();
        splitStates.forEach((id, context) -> splits.add(toSplitType(id, context.state)));
        return splits;
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        splitStates.forEach(
                (id, context) -> {
                    if (rateLimitingEnabled) {
                        rateLimiter.notifyCheckpointComplete(checkpointId);
                    }
                });
    }

    @Override
    public void addSplits(List<SplitT> splits) {
        LOG.info("Adding split(s) to reader: {}", splits);
        // Initialize the state for each split.
        splits.forEach(
                s ->
                        splitStates.put(
                                s.splitId(), new SplitContext<>(s.splitId(), initializedState(s))));
        // Hand over the splits to the split fetcher to start fetch.
        splitFetcherManager.addSplits(splits);
    }

    @Override
    public void notifyNoMoreSplits() {
        LOG.info("Reader received NoMoreSplits event.");
        noMoreSplitsAssignment = true;
        elementsQueue.notifyAvailable();
    }

    @Override
    public void handleSourceEvents(SourceEvent sourceEvent) {
        LOG.info("Received unhandled source event: {}", sourceEvent);
    }

    @Override
    public double getTargetRate() {
        return rateLimiter instanceof DynamicRateLimiter
                ? ((DynamicRateLimiter<SplitT>) rateLimiter).getRate()
                : Double.NaN;
    }

    @Override
    public void updateTargetRate(double recordsPerSecond) {
        if (rateLimiter instanceof DynamicRateLimiter) {
            ((DynamicRateLimiter<SplitT>) rateLimiter).updateRate(recordsPerSecond);
        } else if (!warnedAboutStaticRateLimiter) {
            warnedAboutStaticRateLimiter = true;
            LOG.warn(
                    "Dynamic rate limit is enabled but the rate limiter {} does not support "
                            + "updating its rate; use RateLimiterStrategy#dynamic. The new target "
                            + "rate is ignored.",
                    rateLimiter == null ? "(none)" : rateLimiter.getClass().getName());
        }
    }

    @Override
    public void pauseOrResumeSplits(
            Collection<String> splitsToPause, Collection<String> splitsToResume) {
        splitFetcherManager.pauseOrResumeSplits(splitsToPause, splitsToResume);
    }

    @Override
    public void close() throws Exception {
        LOG.info("Closing Source Reader.");
        splitFetcherManager.close(options.sourceReaderCloseTimeout);
    }

    /**
     * Gets the number of splits the reads has currently assigned.
     *
     * <p>These are the splits that have been added via {@link #addSplits(List)} and have not yet
     * been finished by returning them from the {@link SplitReader#fetch()} as part of {@link
     * RecordsWithSplitIds#finishedSplits()}.
     */
    public int getNumberOfCurrentlyAssignedSplits() {
        return splitStates.size();
    }

    // -------------------- Abstract method to allow different implementations ------------------

    /** Handles the finished splits to clean the state if needed. */
    protected abstract void onSplitFinished(Map<String, SplitStateT> finishedSplitIds);

    /**
     * When new splits are added to the reader. The initialize the state of the new splits.
     *
     * @param split a newly added split.
     */
    protected abstract SplitStateT initializedState(SplitT split);

    /**
     * Convert a mutable SplitStateT to immutable SplitT.
     *
     * @param splitState splitState.
     * @return an immutable Split state.
     */
    protected abstract SplitT toSplitType(String splitId, SplitStateT splitState);

    // ------------------ private helper methods ---------------------

    private InputStatus finishedOrAvailableLater() {
        final boolean allFetchersHaveShutdown = splitFetcherManager.maybeShutdownFinishedFetchers();
        if (!(noMoreSplitsAssignment && allFetchersHaveShutdown)) {
            return InputStatus.NOTHING_AVAILABLE;
        }
        if (elementsQueue.isEmpty()) {
            // We may reach here because of exceptional split fetcher, check it.
            splitFetcherManager.checkErrors();
            return InputStatus.END_OF_INPUT;
        } else {
            // We can reach this case if we just processed all data from the queue and finished a
            // split,
            // and concurrently the fetcher finished another split, whose data is then in the queue.
            return InputStatus.MORE_AVAILABLE;
        }
    }

    // ------------------ private helper classes ---------------------

    private static final class SplitContext<T, SplitStateT> {

        final String splitId;
        final SplitStateT state;
        @Nullable SourceOutput<T> sourceOutput;

        private SplitContext(String splitId, SplitStateT state) {
            this.state = state;
            this.splitId = splitId;
        }

        SourceOutput<T> getOrCreateSplitOutput(
                ReaderOutput<T> mainOutput,
                @Nullable Function<T, Boolean> eofRecordHandler,
                boolean rateLimitingEnabled) {
            if (sourceOutput == null) {
                // The split output should have been created when AddSplitsEvent was processed in
                // SourceOperator. Here we just use this method to get the previously created
                // output.
                sourceOutput = mainOutput.createOutputForSplit(splitId);
                if (eofRecordHandler != null) {
                    sourceOutput = new SourceOutputWrapper<>(sourceOutput, eofRecordHandler);
                }
                if (rateLimitingEnabled) {
                    sourceOutput = new RateLimitingSourceOutputWrapper<>(sourceOutput);
                }
            }
            return sourceOutput;
        }
    }

    /** This output will stop sending records after receiving the eof record. */
    private static final class SourceOutputWrapper<T> implements SourceOutput<T> {
        final SourceOutput<T> sourceOutput;
        final Function<T, Boolean> eofRecordHandler;

        private boolean isStreamEnd = false;

        public SourceOutputWrapper(
                SourceOutput<T> sourceOutput, Function<T, Boolean> eofRecordHandler) {
            this.sourceOutput = sourceOutput;
            this.eofRecordHandler = eofRecordHandler;
        }

        @Override
        public void emitWatermark(Watermark watermark) {
            sourceOutput.emitWatermark(watermark);
        }

        @Override
        public void markIdle() {
            sourceOutput.markIdle();
        }

        @Override
        public void markActive() {
            sourceOutput.markActive();
        }

        @Override
        public void collect(T record) {
            if (!isEndOfStreamReached(record)) {
                sourceOutput.collect(record);
            }
        }

        @Override
        public void collect(T record, long timestamp) {
            if (!isEndOfStreamReached(record)) {
                sourceOutput.collect(record, timestamp);
            }
        }

        /**
         * Judge and handle the eof record.
         *
         * @return whether the record is the eof record.
         */
        private boolean isEndOfStreamReached(T record) {
            if (isStreamEnd) {
                return true;
            }
            if (eofRecordHandler.apply(record)) {
                isStreamEnd = true;
            }
            return isStreamEnd;
        }
    }

    /**
     * A wrapper around {@link SourceOutput} that counts the number of records during the current
     * rate-limiting window.
     *
     * <p>This wrapper is used when rate limiting is enabled to track how many records have been
     * emitted since the last rate limit check, allowing the reader to properly apply backpressure
     * when the rate limit is exceeded.
     *
     * @param <T> The type of records being emitted
     */
    private static final class RateLimitingSourceOutputWrapper<T> implements SourceOutput<T> {
        /** The underlying source output to delegate to. */
        final SourceOutput<T> sourceOutput;

        /** Number of records handled during the current rate-limiting window. */
        private int recordsOfCurrentWindow;

        /**
         * Creates a new RecordCountingSourceOutputWrapper.
         *
         * @param sourceOutput The underlying source output to wrap
         */
        public RateLimitingSourceOutputWrapper(SourceOutput<T> sourceOutput) {
            this.sourceOutput = sourceOutput;
            this.recordsOfCurrentWindow = 0;
        }

        @Override
        public void emitWatermark(Watermark watermark) {
            sourceOutput.emitWatermark(watermark);
        }

        @Override
        public void markIdle() {
            sourceOutput.markIdle();
        }

        @Override
        public void markActive() {
            sourceOutput.markActive();
        }

        @Override
        public void collect(T record) {
            sourceOutput.collect(record);
            recordsOfCurrentWindow++;
        }

        @Override
        public void collect(T record, long timestamp) {
            sourceOutput.collect(record, timestamp);
            recordsOfCurrentWindow++;
        }

        /**
         * Gets the recordsOfCurrentWindow.
         *
         * @return the number of current window.
         */
        public int getRecordsOfCurrentWindow() {
            return recordsOfCurrentWindow;
        }

        /** Resets the recordsOfCurrentWindow to 0. */
        public void resetWindowRecordCount() {
            recordsOfCurrentWindow = 0;
        }
    }
}
