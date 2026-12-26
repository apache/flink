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

package org.apache.flink.connector.base.source.hybrid;

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderInfo;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.api.connector.source.mocks.MockSourceSplit;
import org.apache.flink.api.connector.source.mocks.MockSplitEnumeratorContext;
import org.apache.flink.connector.base.source.reader.mocks.MockBaseSource;
import org.apache.flink.connector.base.source.reader.mocks.MockSplitEnumerator;
import org.apache.flink.mock.Whitebox;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link HybridSourceSplitEnumerator}. */
class HybridSourceSplitEnumeratorTest {

    private static final int SUBTASK0 = 0;
    private static final int SUBTASK1 = 1;
    private static final MockBaseSource MOCK_SOURCE = new MockBaseSource(1, 1, Boundedness.BOUNDED);

    private HybridSource<Integer> source;
    private MockSplitEnumeratorContext<HybridSourceSplit> context;
    private HybridSourceSplitEnumerator enumerator;
    private HybridSourceSplit splitFromSource0;
    private HybridSourceSplit splitFromSource1;
    private final List<String> sentToReaders = new ArrayList<>();

    private void setupEnumeratorAndTriggerSourceSwitch() {
        context =
                new MockSplitEnumeratorContext<HybridSourceSplit>(2) {
                    @Override
                    public void sendEventToSourceReader(int subtaskId, SourceEvent event) {
                        super.sendEventToSourceReader(subtaskId, event);
                        sentToReaders.add("source " + ((SwitchSourceEvent) event).sourceIndex());
                    }

                    @Override
                    public void assignSplits(SplitsAssignment<HybridSourceSplit> assignment) {
                        super.assignSplits(assignment);
                        sentToReaders.add("splits");
                    }

                    @Override
                    public void signalNoMoreSplits(int subtask) {
                        super.signalNoMoreSplits(subtask);
                        sentToReaders.add("no more splits");
                    }

                    @Override
                    public void signalIntermediateNoMoreSplits(int subtask) {
                        sentToReaders.add("no more splits");
                    }
                };
        source = HybridSource.builder(MOCK_SOURCE).addSource(MOCK_SOURCE).build();

        enumerator = (HybridSourceSplitEnumerator) source.createEnumerator(context);
        enumerator.start();
        // mock enumerator assigns splits once all readers are registered
        registerReader(context, enumerator, SUBTASK0);
        assertThat(context.getSplitsAssignmentSequence()).isEmpty();
        registerReader(context, enumerator, SUBTASK1);
        assertThat(context.getSplitsAssignmentSequence()).isEmpty();
        enumerator.handleSourceEvent(SUBTASK0, new SourceReaderFinishedEvent(-1));
        assertThat(context.getSplitsAssignmentSequence()).isEmpty();
        enumerator.handleSourceEvent(SUBTASK1, new SourceReaderFinishedEvent(-1));
        assertThat(context.getSplitsAssignmentSequence()).hasSize(1);
        splitFromSource0 =
                context.getSplitsAssignmentSequence().get(0).assignment().get(SUBTASK0).get(0);
        assertThat(splitFromSource0.sourceIndex()).isEqualTo(0);
        assertThat(getCurrentSourceIndex(enumerator)).isEqualTo(0);

        // trigger source switch
        enumerator.handleSourceEvent(SUBTASK0, new SourceReaderFinishedEvent(0));
        assertThat(getCurrentSourceIndex(enumerator)).as("one reader finished").isEqualTo(0);
        enumerator.handleSourceEvent(SUBTASK1, new SourceReaderFinishedEvent(0));
        assertThat(getCurrentSourceIndex(enumerator)).as("both readers finished").isEqualTo(1);
        assertThat(context.getSplitsAssignmentSequence())
                .as("switch triggers split assignment")
                .hasSize(2);
        splitFromSource1 =
                context.getSplitsAssignmentSequence().get(1).assignment().get(SUBTASK0).get(0);
        assertThat(splitFromSource1.sourceIndex()).isEqualTo(1);
        enumerator.handleSourceEvent(SUBTASK1, new SourceReaderFinishedEvent(SUBTASK1));
        assertThat(getCurrentSourceIndex(enumerator)).as("reader without assignment").isEqualTo(1);
    }

    @Test
    void testHighCardinalitySources() {
        context = new MockSplitEnumeratorContext<>(2);
        HybridSource.HybridSourceBuilder<Integer, MockSplitEnumerator> hybridSourceBuilder =
                HybridSource.builder(MOCK_SOURCE);
        final int maxSources = 130;
        for (int i = 1; i < maxSources; i++) {
            hybridSourceBuilder = hybridSourceBuilder.addSource(MOCK_SOURCE);
        }
        source = hybridSourceBuilder.build();
        enumerator = (HybridSourceSplitEnumerator) source.createEnumerator(context);
        enumerator.start();
        // mock enumerator assigns splits once all readers are registered
        registerReader(context, enumerator, SUBTASK0);
        assertThat(context.getSplitsAssignmentSequence()).isEmpty();
        registerReader(context, enumerator, SUBTASK1);
        assertThat(context.getSplitsAssignmentSequence()).isEmpty();
        enumerator.handleSourceEvent(SUBTASK0, new SourceReaderFinishedEvent(-1));
        assertThat(context.getSplitsAssignmentSequence()).isEmpty();
        enumerator.handleSourceEvent(SUBTASK1, new SourceReaderFinishedEvent(-1));
        assertThat(context.getSplitsAssignmentSequence()).hasSize(1);
        splitFromSource0 =
                context.getSplitsAssignmentSequence().get(0).assignment().get(SUBTASK0).get(0);
        assertThat(splitFromSource0.sourceIndex()).isEqualTo(0);
        assertThat(getCurrentSourceIndex(enumerator)).isEqualTo(0);

        for (int i = 0; i < maxSources; i++) {
            enumerator.handleSourceEvent(SUBTASK0, new SourceReaderFinishedEvent(i));
            assertThat(getCurrentSourceIndex(enumerator)).as("one reader finished").isEqualTo(i);
            enumerator.handleSourceEvent(SUBTASK1, new SourceReaderFinishedEvent(i));
            if (i < maxSources - 1) {
                assertThat(getCurrentSourceIndex(enumerator))
                        .as("both readers finished")
                        .isEqualTo(i + 1);
                assertThat(context.getSplitsAssignmentSequence())
                        .as("switch triggers split assignment")
                        .hasSize(i + 2);
                splitFromSource1 =
                        context.getSplitsAssignmentSequence()
                                .get(i)
                                .assignment()
                                .get(SUBTASK0)
                                .get(0);
                assertThat(splitFromSource1.sourceIndex()).isEqualTo(i);
            } else {
                assertThat(getCurrentSourceIndex(enumerator))
                        .as("both readers finished")
                        .isEqualTo(maxSources - 1);
            }
        }
        enumerator.handleSourceEvent(SUBTASK1, new SourceReaderFinishedEvent(SUBTASK1));
        assertThat(getCurrentSourceIndex(enumerator))
                .as("reader without assignment")
                .isEqualTo(maxSources - 1);
    }

    @Test
    void testRegisterReaderAfterSwitchAndReaderReset() {
        setupEnumeratorAndTriggerSourceSwitch();

        // add split of previous source back (simulates reader reset during recovery)
        context.getSplitsAssignmentSequence().clear();
        enumerator.addReader(SUBTASK0);
        enumerator.addSplitsBack(Collections.singletonList(splitFromSource0), SUBTASK0);
        assertThat(context.getSplitsAssignmentSequence()).isEmpty();
        enumerator.handleSourceEvent(SUBTASK0, new SourceReaderFinishedEvent(-1));
        assertSplitAssignment(
                "addSplitsBack triggers assignment when reader registered",
                context,
                1,
                splitFromSource0,
                SUBTASK0);

        // remove reader from context
        context.getSplitsAssignmentSequence().clear();
        context.unregisterReader(SUBTASK0);
        enumerator.addSplitsBack(Collections.singletonList(splitFromSource0), SUBTASK0);
        assertThat(context.getSplitsAssignmentSequence())
                .as("addSplitsBack doesn't trigger assignment when reader not registered")
                .isEmpty();
        registerReader(context, enumerator, SUBTASK0);
        assertThat(context.getSplitsAssignmentSequence()).isEmpty();
        enumerator.handleSourceEvent(SUBTASK0, new SourceReaderFinishedEvent(-1));
        assertSplitAssignment(
                "registerReader triggers assignment", context, 1, splitFromSource0, SUBTASK0);
    }

    @Test
    void testHandleSplitRequestAfterSwitchAndReaderReset() {
        setupEnumeratorAndTriggerSourceSwitch();

        UnderlyingEnumeratorWrapper underlyingEnumeratorWrapper =
                new UnderlyingEnumeratorWrapper(getCurrentEnumerator(enumerator));
        Whitebox.setInternalState(enumerator, "currentEnumerator", underlyingEnumeratorWrapper);

        List<MockSourceSplit> mockSourceSplits =
                Whitebox.getInternalState(underlyingEnumeratorWrapper.enumerator, "splits");
        assertThat(mockSourceSplits).isEmpty();

        // simulate reader reset to before switch by adding split of previous source back
        context.getSplitsAssignmentSequence().clear();
        assertThat(getCurrentSourceIndex(enumerator)).as("current enumerator").isEqualTo(1);

        assertThat(underlyingEnumeratorWrapper.handleSplitRequests).isEmpty();
        enumerator.handleSplitRequest(SUBTASK0, "fakehostname");

        SwitchedSources switchedSources = new SwitchedSources();
        switchedSources.put(1, MOCK_SOURCE);

        assertSplitAssignment(
                "handleSplitRequest triggers assignment of split by underlying enumerator",
                context,
                1,
                HybridSourceSplit.wrapSplit(
                        UnderlyingEnumeratorWrapper.SPLIT_1, 1, switchedSources),
                SUBTASK0);

        // handleSplitRequest invalid during reset
        enumerator.addSplitsBack(Collections.singletonList(splitFromSource0), SUBTASK0);
        assertThatThrownBy(() -> enumerator.handleSplitRequest(SUBTASK0, "fakehostname"))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void testRegisteredReadersExcludeReadersReplayingAnEarlierSource() {
        setupEnumeratorAndTriggerSourceSwitch();
        SplitEnumeratorContext<MockSourceSplit> currentContext =
                Whitebox.getInternalState(getCurrentEnumerator(enumerator), "context");
        assertThat(currentContext.registeredReaders()).containsOnlyKeys(SUBTASK0, SUBTASK1);

        restartReaderOnPreviousSource(SUBTASK0);
        assertThat(currentContext.registeredReaders()).containsOnlyKeys(SUBTASK1);
        restartReaderOnPreviousSource(SUBTASK1);
        assertThat(currentContext.registeredReaders()).isEmpty();
    }

    @Test
    void testRegisteredReadersExcludeARestartedReaderBeforeItIsSwitched() {
        setupEnumeratorAndTriggerSourceSwitch();
        SplitEnumeratorContext<MockSourceSplit> currentContext =
                Whitebox.getInternalState(getCurrentEnumerator(enumerator), "context");

        context.unregisterReader(SUBTASK1);
        context.unregisterReader(SUBTASK0);
        registerReader(context, enumerator, SUBTASK0);
        assertThat(currentContext.registeredReaders()).isEmpty();
    }

    @Test
    void testReaderReplayingAnEarlierSourceIsSignalledItsEnd() {
        setupEnumeratorAndTriggerSourceSwitch();
        sentToReaders.clear();

        enumerator.addSplitsBack(Collections.singletonList(splitFromSource0), SUBTASK0);
        restartReaderOnPreviousSource(SUBTASK0);
        assertThat(sentToReaders).containsExactly("source 0", "splits", "no more splits");

        sentToReaders.clear();
        restartReaderOnPreviousSource(SUBTASK1);
        assertThat(sentToReaders).containsExactly("source 0", "no more splits");

        sentToReaders.clear();
        enumerator.handleSourceEvent(SUBTASK0, new SourceReaderFinishedEvent(0));
        assertThat(sentToReaders).contains("source 1").doesNotContain("no more splits");
    }

    @Test
    void testSplitRequestOfReaderReplayingAnEarlierSourceIsIgnored() {
        setupEnumeratorAndTriggerSourceSwitch();
        UnderlyingEnumeratorWrapper underlyingEnumeratorWrapper =
                new UnderlyingEnumeratorWrapper(getCurrentEnumerator(enumerator));
        Whitebox.setInternalState(enumerator, "currentEnumerator", underlyingEnumeratorWrapper);

        restartReaderOnPreviousSource(SUBTASK0);
        enumerator.handleSplitRequest(SUBTASK0, "fakehostname");
        assertThat(underlyingEnumeratorWrapper.handleSplitRequests).isEmpty();

        enumerator.handleSourceEvent(SUBTASK0, new SourceReaderFinishedEvent(0));
        enumerator.handleSplitRequest(SUBTASK0, "fakehostname");
        assertThat(underlyingEnumeratorWrapper.handleSplitRequests).containsExactly(SUBTASK0);
    }

    private void restartReaderOnPreviousSource(int subtask) {
        context.unregisterReader(subtask);
        registerReader(context, enumerator, subtask);
        enumerator.handleSourceEvent(subtask, new SourceReaderRestoredEvent(0));
        assertThat(
                        Whitebox.<Map<Integer, Integer>>getInternalState(
                                        enumerator, "readerSourceIndex")
                                .get(subtask))
                .isEqualTo(0);
    }

    @Test
    void testRestoredReaderIsSwitchedToItsSource() throws Exception {
        MockBaseSource[] sources = setupEnumeratorOnTheLastOfThreeSources();
        restoreEnumerator(2);

        registerReader(context, enumerator, SUBTASK0);
        enumerator.handleSourceEvent(SUBTASK0, new SourceReaderRestoredEvent(1));
        assertThat(switchedSources(SUBTASK0)).containsExactly(sources[1]);
        enumerator.handleSourceEvent(SUBTASK0, new SourceReaderFinishedEvent(1));
        assertThat(switchedSources(SUBTASK0)).containsExactly(sources[1], sources[2]);

        registerReader(context, enumerator, SUBTASK1);
        enumerator.handleSourceEvent(SUBTASK1, new SourceReaderFinishedEvent(-1));
        assertThat(switchedSources(SUBTASK1)).containsExactly(sources[2]);
    }

    @Test
    void testReaderRestoredOnTheCurrentSourceIsAddedToItsEnumerator() throws Exception {
        MockBaseSource[] sources = setupEnumeratorOnTheLastOfThreeSources();
        restoreEnumerator(1);

        registerReader(context, enumerator, SUBTASK0);
        enumerator.handleSourceEvent(SUBTASK0, new SourceReaderRestoredEvent(2));
        assertThat(switchedSources(SUBTASK0)).containsExactly(sources[2]);
        SplitEnumeratorContext<MockSourceSplit> currentContext =
                Whitebox.getInternalState(getCurrentEnumerator(enumerator), "context");
        assertThat(currentContext.registeredReaders()).containsOnlyKeys(SUBTASK0);
    }

    @Test
    void testPendingSplitsAreRestored() throws Exception {
        MockBaseSource[] sources = setupEnumeratorOnTheLastOfThreeSources();
        context.unregisterReader(SUBTASK1);
        enumerator.addSplitsBack(Arrays.asList(splitFromSource1, splitFromSource0), SUBTASK1);
        restoreEnumerator(1);

        registerReader(context, enumerator, SUBTASK0);
        enumerator.handleSourceEvent(SUBTASK0, new SourceReaderFinishedEvent(-1));
        assertThat(switchedSources(SUBTASK0)).containsExactly(sources[0]);
        assertThat(assignedSplits(SUBTASK0)).containsExactly(splitFromSource0);
        assertThat(enumerator.snapshotState(1).getPendingSplits())
                .containsOnlyKeys(SUBTASK0)
                .containsValue(Collections.singletonList(splitFromSource1));

        enumerator.handleSourceEvent(SUBTASK0, new SourceReaderFinishedEvent(0));
        assertThat(assignedSplits(SUBTASK0)).containsExactly(splitFromSource0, splitFromSource1);
        assertThat(enumerator.snapshotState(2).getPendingSplits()).isEmpty();
    }

    @Test
    void testRestoredReaderStartsAtItsLowestPendingSplit() throws Exception {
        MockBaseSource[] sources = setupEnumeratorOnTheLastOfThreeSources();
        context.unregisterReader(SUBTASK0);
        enumerator.addSplitsBack(Collections.singletonList(splitFromSource0), SUBTASK0);
        restoreEnumerator(2);

        registerReader(context, enumerator, SUBTASK0);
        enumerator.handleSourceEvent(SUBTASK0, new SourceReaderRestoredEvent(1));
        assertThat(switchedSources(SUBTASK0)).containsExactly(sources[0]);
    }

    private MockBaseSource[] setupEnumeratorOnTheLastOfThreeSources() {
        MockBaseSource[] sources = new MockBaseSource[3];
        for (int i = 0; i < sources.length; i++) {
            sources[i] = new MockBaseSource(1, 1, Boundedness.BOUNDED);
        }
        source =
                HybridSource.builder(sources[0])
                        .addSource(sources[1])
                        .addSource(sources[2])
                        .build();
        context = new MockSplitEnumeratorContext<>(2);
        enumerator = (HybridSourceSplitEnumerator) source.createEnumerator(context);
        enumerator.start();
        registerReader(context, enumerator, SUBTASK0);
        registerReader(context, enumerator, SUBTASK1);
        for (int finishedSource = -1; finishedSource < 2; finishedSource++) {
            enumerator.handleSourceEvent(SUBTASK0, new SourceReaderFinishedEvent(finishedSource));
            enumerator.handleSourceEvent(SUBTASK1, new SourceReaderFinishedEvent(finishedSource));
        }
        assertThat(getCurrentSourceIndex(enumerator)).isEqualTo(2);
        splitFromSource0 = assignedSplits(SUBTASK0).get(0);
        splitFromSource1 = assignedSplits(SUBTASK0).get(1);
        assertThat(splitFromSource1.sourceIndex()).isEqualTo(1);
        return sources;
    }

    private void restoreEnumerator(int parallelism) throws Exception {
        HybridSourceEnumeratorStateSerializer serializer =
                new HybridSourceEnumeratorStateSerializer();
        byte[] state = serializer.serialize(enumerator.snapshotState(0));
        context = new MockSplitEnumeratorContext<>(parallelism);
        enumerator =
                (HybridSourceSplitEnumerator)
                        source.restoreEnumerator(
                                context, serializer.deserialize(serializer.getVersion(), state));
        enumerator.start();
    }

    private List<Source> switchedSources(int subtask) throws Exception {
        return context.getSentSourceEvent().get(subtask).stream()
                .map(event -> ((SwitchSourceEvent) event).source())
                .collect(Collectors.toList());
    }

    private List<HybridSourceSplit> assignedSplits(int subtask) {
        return context.getSplitsAssignmentSequence().stream()
                .flatMap(
                        assignment ->
                                assignment
                                        .assignment()
                                        .getOrDefault(subtask, Collections.emptyList())
                                        .stream())
                .collect(Collectors.toList());
    }

    @Test
    void testRestoreEnumerator() throws Exception {
        setupEnumeratorAndTriggerSourceSwitch();
        enumerator = (HybridSourceSplitEnumerator) source.createEnumerator(context);
        enumerator.start();
        HybridSourceEnumeratorState enumeratorState = enumerator.snapshotState(0);
        MockSplitEnumerator underlyingEnumerator = getCurrentEnumerator(enumerator);
        assertThat(
                        (List<MockSourceSplit>)
                                Whitebox.getInternalState(underlyingEnumerator, "splits"))
                .hasSize(1);
        enumerator =
                (HybridSourceSplitEnumerator) source.restoreEnumerator(context, enumeratorState);
        enumerator.start();
        underlyingEnumerator = getCurrentEnumerator(enumerator);
        assertThat(
                        (List<MockSourceSplit>)
                                Whitebox.getInternalState(underlyingEnumerator, "splits"))
                .hasSize(1);
    }

    @Test
    void testRestoreEnumeratorAfterFirstSourceWithoutRestoredSplits() throws Exception {
        setupEnumeratorAndTriggerSourceSwitch();
        HybridSourceEnumeratorState enumeratorState = enumerator.snapshotState(0);
        MockSplitEnumerator underlyingEnumerator = getCurrentEnumerator(enumerator);
        assertThat(
                        (List<MockSourceSplit>)
                                Whitebox.getInternalState(underlyingEnumerator, "splits"))
                .hasSize(0);
        enumerator =
                (HybridSourceSplitEnumerator) source.restoreEnumerator(context, enumeratorState);
        enumerator.start();
        // subtask starts at -1 since it has no splits after restore
        enumerator.handleSourceEvent(SUBTASK0, new SourceReaderFinishedEvent(-1));
        underlyingEnumerator = getCurrentEnumerator(enumerator);
        assertThat(
                        (List<MockSourceSplit>)
                                Whitebox.getInternalState(underlyingEnumerator, "splits"))
                .hasSize(0);
    }

    @Test
    void testDefaultMethodDelegation() throws Exception {
        setupEnumeratorAndTriggerSourceSwitch();
        SplitEnumerator<MockSourceSplit, Object> underlyingEnumeratorSpy =
                Mockito.spy((SplitEnumerator) getCurrentEnumerator(enumerator));
        Whitebox.setInternalState(enumerator, "currentEnumerator", underlyingEnumeratorSpy);

        enumerator.notifyCheckpointComplete(1);
        Mockito.verify(underlyingEnumeratorSpy).notifyCheckpointComplete(1);

        enumerator.notifyCheckpointAborted(2);
        Mockito.verify(underlyingEnumeratorSpy).notifyCheckpointAborted(2);

        SwitchSourceEvent se = new SwitchSourceEvent(0, null, false);
        enumerator.handleSourceEvent(0, se);
        Mockito.verify(underlyingEnumeratorSpy).handleSourceEvent(0, se);
    }

    @Test
    void testInterceptNoMoreSplitEvent() {
        context = new MockSplitEnumeratorContext<>(2);
        source = HybridSource.builder(MOCK_SOURCE).addSource(MOCK_SOURCE).build();

        enumerator = (HybridSourceSplitEnumerator) source.createEnumerator(context);
        enumerator.start();
        // mock enumerator assigns splits once all readers are registered
        // At this time, hasNoMoreSplit check will call context.signalIntermediateNoMoreSplits
        registerReader(context, enumerator, SUBTASK0);
        registerReader(context, enumerator, SUBTASK1);
        enumerator.handleSourceEvent(SUBTASK0, new SourceReaderFinishedEvent(-1));
        enumerator.handleSourceEvent(SUBTASK1, new SourceReaderFinishedEvent(-1));
        assertThat(context.hasNoMoreSplits(0)).isFalse();
        assertThat(context.hasNoMoreSplits(1)).isFalse();
        splitFromSource0 =
                context.getSplitsAssignmentSequence().get(0).assignment().get(SUBTASK0).get(0);

        // task read finished, hasNoMoreSplit check will call context.signalNoMoreSplits, this is
        // final finished event
        enumerator.handleSourceEvent(SUBTASK0, new SourceReaderFinishedEvent(0));
        enumerator.handleSourceEvent(SUBTASK1, new SourceReaderFinishedEvent(0));
        assertThat(context.hasNoMoreSplits(0)).isTrue();
        assertThat(context.hasNoMoreSplits(1)).isTrue();

        // test add splits back, then SUBTASK0 restore splitFromSource0 split
        // reset splits assignment & previous subtaskHasNoMoreSplits flag.
        context.getSplitsAssignmentSequence().clear();
        context.resetNoMoreSplits(0);
        enumerator.addReader(SUBTASK0);
        enumerator.addSplitsBack(Collections.singletonList(splitFromSource0), SUBTASK0);
        enumerator.handleSourceEvent(SUBTASK0, new SourceReaderFinishedEvent(-1));
        assertThat(context.hasNoMoreSplits(0)).isFalse();
        enumerator.handleSourceEvent(SUBTASK0, new SourceReaderFinishedEvent(0));
        assertThat(context.hasNoMoreSplits(0)).isTrue();
    }

    @Test
    void testMultiSubtaskSwitchEnumerator() {
        context = new MockSplitEnumeratorContext<>(2);
        source =
                HybridSource.builder(MOCK_SOURCE)
                        .addSource(MOCK_SOURCE)
                        .addSource(MOCK_SOURCE)
                        .build();

        enumerator = (HybridSourceSplitEnumerator) source.createEnumerator(context);
        enumerator.start();

        registerReader(context, enumerator, SUBTASK0);
        registerReader(context, enumerator, SUBTASK1);
        enumerator.handleSourceEvent(SUBTASK0, new SourceReaderFinishedEvent(-1));
        enumerator.handleSourceEvent(SUBTASK1, new SourceReaderFinishedEvent(-1));

        assertThat(getCurrentSourceIndex(enumerator)).isEqualTo(0);
        enumerator.handleSourceEvent(SUBTASK0, new SourceReaderFinishedEvent(0));
        assertThat(getCurrentSourceIndex(enumerator)).isEqualTo(0);
        enumerator.handleSourceEvent(SUBTASK1, new SourceReaderFinishedEvent(0));
        assertThat(getCurrentSourceIndex(enumerator))
                .as("all reader finished source-0")
                .isEqualTo(1);

        enumerator.handleSourceEvent(SUBTASK0, new SourceReaderFinishedEvent(1));
        assertThat(getCurrentSourceIndex(enumerator))
                .as(
                        "only reader-0 has finished reading, reader-1 is not yet done, so do not switch to the next source")
                .isEqualTo(1);
        enumerator.handleSourceEvent(SUBTASK1, new SourceReaderFinishedEvent(1));
        assertThat(getCurrentSourceIndex(enumerator))
                .as("all reader finished source-1")
                .isEqualTo(2);
    }

    private static class UnderlyingEnumeratorWrapper
            implements SplitEnumerator<MockSourceSplit, Object> {
        private static final MockSourceSplit SPLIT_1 = new MockSourceSplit(0, 0, 1);
        private final List<Integer> handleSplitRequests = new ArrayList<>();
        private final MockSplitEnumerator enumerator;
        private final SplitEnumeratorContext context;

        private UnderlyingEnumeratorWrapper(MockSplitEnumerator enumerator) {
            this.enumerator = enumerator;
            this.context = Whitebox.getInternalState(enumerator, "context");
        }

        @Override
        public void handleSplitRequest(int subtaskId, String requesterHostname) {
            handleSplitRequests.add(subtaskId);
            context.assignSplits(new SplitsAssignment(SPLIT_1, subtaskId));
        }

        @Override
        public void start() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addSplitsBack(List splits, int subtaskId) {
            enumerator.addSplitsBack(splits, subtaskId);
        }

        @Override
        public void addReader(int subtaskId) {
            enumerator.addReader(subtaskId);
        }

        @Override
        public Object snapshotState(long checkpointId) throws Exception {
            return enumerator.snapshotState(checkpointId);
        }

        @Override
        public void close() throws IOException {
            enumerator.close();
        }
    }

    private static void assertSplitAssignment(
            String reason,
            MockSplitEnumeratorContext<HybridSourceSplit> context,
            int size,
            HybridSourceSplit split,
            int subtask) {
        assertThat(context.getSplitsAssignmentSequence()).as(reason).hasSize(size);
        assertThat(
                        context.getSplitsAssignmentSequence()
                                .get(size - 1)
                                .assignment()
                                .get(subtask)
                                .get(0))
                .as(reason)
                .isEqualTo(split);
    }

    private static void registerReader(
            MockSplitEnumeratorContext<HybridSourceSplit> context,
            HybridSourceSplitEnumerator enumerator,
            int reader) {
        context.registerReader(new ReaderInfo(reader, "location 0"));
        enumerator.addReader(reader);
    }

    private static int getCurrentSourceIndex(HybridSourceSplitEnumerator enumerator) {
        return Whitebox.getInternalState(enumerator, "currentSourceIndex");
    }

    private static MockSplitEnumerator getCurrentEnumerator(
            HybridSourceSplitEnumerator enumerator) {
        return Whitebox.getInternalState(enumerator, "currentEnumerator");
    }
}
