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

package org.apache.flink.table.runtime.operators.process;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.functions.DefaultOpenContext;
import org.apache.flink.api.common.functions.util.FunctionUtils;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.KeyedStateStore;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.State;
import org.apache.flink.api.common.state.StateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.runtime.state.KeyedStateBackend;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;
import org.apache.flink.streaming.api.operators.AbstractStreamOperatorV2;
import org.apache.flink.streaming.api.operators.InternalTimer;
import org.apache.flink.streaming.api.operators.InternalTimerService;
import org.apache.flink.streaming.api.operators.StreamOperatorParameters;
import org.apache.flink.streaming.api.operators.Triggerable;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.table.api.TableRuntimeException;
import org.apache.flink.table.api.dataview.ListView;
import org.apache.flink.table.api.dataview.MapView;
import org.apache.flink.table.api.dataview.ValueView;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.functions.ProcessTableFunction;
import org.apache.flink.table.functions.ProcessTableFunction.TimeContext;
import org.apache.flink.table.functions.TableSemantics;
import org.apache.flink.table.runtime.dataview.DataViewUtils;
import org.apache.flink.table.runtime.generated.HashFunction;
import org.apache.flink.table.runtime.generated.ProcessTableRunner;
import org.apache.flink.table.runtime.generated.ProcessTableRunner.StateHandle;
import org.apache.flink.table.runtime.generated.RecordEqualiser;
import org.apache.flink.table.runtime.operators.process.BroadcastStateAdapters.BroadcastMapState;
import org.apache.flink.table.runtime.operators.process.BroadcastStateAdapters.BroadcastValueState;
import org.apache.flink.table.runtime.operators.process.TimeConverter.InstantTimeConverter;
import org.apache.flink.table.runtime.operators.process.TimeConverter.LocalDateTimeConverter;
import org.apache.flink.table.runtime.operators.process.TimeConverter.LongTimeConverter;
import org.apache.flink.table.runtime.typeutils.ExternalSerializer;
import org.apache.flink.table.runtime.typeutils.InternalSerializers;
import org.apache.flink.table.runtime.typeutils.StringDataSerializer;
import org.apache.flink.table.runtime.util.RuntimeChangelogMode;
import org.apache.flink.table.runtime.util.StateConfigUtil;
import org.apache.flink.table.types.CollectionDataType;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.KeyValueDataType;
import org.apache.flink.table.types.logical.LogicalType;

import javax.annotation.Nullable;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Base class for operators for {@link ProcessTableFunction}. */
@Internal
public abstract class AbstractProcessTableOperator extends AbstractStreamOperatorV2<RowData>
        implements Triggerable<RowData, Object> {

    protected final List<RuntimeTableSemantics> tableSemantics;
    protected final ProcessTableRunner processTableRunner;

    private final List<RuntimeStateInfo> stateInfos;
    private final HashFunction[] stateHashCode;
    private final RecordEqualiser[] stateEquals;
    private final RuntimeChangelogMode producedChangelogMode;

    private transient ChangelogMode changelogMode;
    private transient ReadableInternalTimeContext internalTimeContext;
    private transient ReadableInternalTimeContext broadcastTimeContext;
    private transient PassThroughCollectorBase evalCollector;
    private transient PassAllCollector onTimerCollector;
    private transient StateDescriptor<?, ?>[] stateDescriptors;
    private transient StateHandle[] stateHandles;
    private transient List<String> keyedStateNames;

    private transient @Nullable MapState<StringData, Long> namedTimersMapState;
    private transient @Nullable InternalTimerService<StringData> namedTimerService;
    private transient @Nullable InternalTimerService<VoidNamespace> unnamedTimerService;

    public AbstractProcessTableOperator(
            StreamOperatorParameters<RowData> parameters,
            List<RuntimeTableSemantics> tableSemantics,
            List<RuntimeStateInfo> stateInfos,
            ProcessTableRunner processTableRunner,
            HashFunction[] stateHashCode,
            RecordEqualiser[] stateEquals,
            RuntimeChangelogMode producedChangelogMode) {
        // Operator always has at least one input (i.e. empty values)
        super(parameters, Math.max(tableSemantics.size(), 1));
        this.tableSemantics = tableSemantics;
        this.stateInfos = stateInfos;
        this.processTableRunner = processTableRunner;
        this.stateHashCode = stateHashCode;
        this.stateEquals = stateEquals;
        this.producedChangelogMode = producedChangelogMode;
    }

    @Override
    public void open() throws Exception {
        super.open();

        final RunnerContext runnerContext = new RunnerContext();
        final RunnerOnTimerContext runnerOnTimerContext = new RunnerOnTimerContext();

        this.changelogMode = producedChangelogMode.deserialize();

        setTimerServices();
        setTimeContext();
        setCollectors();
        setStateDescriptors();
        setStateHandles();

        processTableRunner.initialize(
                stateHandles,
                shouldEmitRowtime(),
                runnerContext,
                runnerOnTimerContext,
                evalCollector,
                onTimerCollector);

        // Open runner
        FunctionUtils.setFunctionRuntimeContext(processTableRunner, getRuntimeContext());
        FunctionUtils.openFunction(processTableRunner, DefaultOpenContext.INSTANCE);
    }

    @Override
    public final boolean useInterruptibleTimers(ReadableConfig config) {
        return true;
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        super.processWatermark(mark);
    }

    @Override
    public void onEventTime(InternalTimer<RowData, Object> timer) throws Exception {
        final Object namedTimer = timer.getNamespace();
        boolean isNamedTimer = namedTimer != VoidNamespace.INSTANCE;
        // Remove the fired timer's state entry immediately to prevent stale entries from
        // accumulating. Without this, entries for fired timers would persist until the same
        // timer name is re-registered or the state is explicitly cleared.
        if (isNamedTimer) {
            namedTimersMapState.remove((StringData) namedTimer);
        }
        processTableRunner.ingestTimerEvent(
                timer.getKey(),
                isNamedTimer ? (StringData) namedTimer : null,
                timer.getTimestamp());
        processTableRunner.processOnTimer();
    }

    @Override
    public void onProcessingTime(InternalTimer<RowData, Object> timer) throws Exception {}

    /**
     * Every key enters the operator through this method. Timers and state compare keys via {@link
     * Object#equals(Object)}, which is only guaranteed to have value semantics for binary keys.
     */
    @Override
    public void setCurrentKey(Object key) {
        if (!(key instanceof BinaryRowData)) {
            throw new IllegalStateException(
                    "Partition keys must be BinaryRowData but was: " + key.getClass().getName());
        }
        super.setCurrentKey(key);
    }

    /**
     * Calls the function for every set that holds at least one state entry on this virtual
     * processor. The previously ingested broadcast row is passed together with the set's key
     * context.
     */
    protected void notifyStatefulSets() throws Exception {
        // Keys are materialized upfront because state backends don't support modifications of
        // state while iterating over its keys
        final KeyedStateBackend<RowData> keyedStateBackend = getKeyedStateBackend();
        final List<RowData> keys;
        try (Stream<RowData> keyStream =
                keyedStateBackend.getKeys(keyedStateNames, VoidNamespace.INSTANCE)) {
            keys = keyStream.collect(Collectors.toList());
        }
        for (RowData key : keys) {
            setCurrentKey(key);
            processTableRunner.ingestBroadcastNotification(key);
            processTableRunner.processEval();
        }
    }

    // --------------------------------------------------------------------------------------------
    // Context implementation
    // --------------------------------------------------------------------------------------------

    /** Implementation of {@link ProcessTableFunction.Context}. */
    @Internal
    public class RunnerContext implements ProcessTableFunction.Context {

        private final Map<String, RuntimeTableSemantics> tableSemanticsMap;
        private final Map<String, Integer> stateNameToPosMap;

        RunnerContext() {
            this.tableSemanticsMap = createTableSemanticsMap();
            this.stateNameToPosMap = createStateNameToPosMap();
        }

        private Map<String, RuntimeTableSemantics> createTableSemanticsMap() {
            return tableSemantics.stream()
                    .map(inputSemantics -> Map.entry(inputSemantics.getArgName(), inputSemantics))
                    .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        }

        private Map<String, Integer> createStateNameToPosMap() {
            final Map<String, Integer> stateNameToPosMap = new HashMap<>();
            for (int i = 0; i < stateInfos.size(); i++) {
                stateNameToPosMap.put(stateInfos.get(i).getStateName(), i);
            }
            return stateNameToPosMap;
        }

        @Override
        @SuppressWarnings({"unchecked"})
        public <TimeType> TimeContext<TimeType> timeContext(Class<TimeType> conversionClass) {
            final TimeConverter<?> timeConverter;
            if (conversionClass == Instant.class) {
                timeConverter = InstantTimeConverter.INSTANCE;
            } else if (conversionClass == LocalDateTime.class) {
                timeConverter = LocalDateTimeConverter.INSTANCE;
            } else if (conversionClass == Long.class) {
                timeConverter = LongTimeConverter.INSTANCE;
            } else {
                throw new TableRuntimeException(
                        "Unsupported conversion class for TimeContext: "
                                + conversionClass.getName());
            }

            final ReadableInternalTimeContext timeContext = currentTimeContext();
            timeContext.setTime(
                    processTableRunner.getTableWatermark(),
                    combinedWatermark.getCombinedWatermark(),
                    processTableRunner.getTime());

            return (TimeContext<TimeType>) new ExternalTimeContext<>(timeContext, timeConverter);
        }

        @Override
        public TableSemantics tableSemanticsFor(String argName) {
            final RuntimeTableSemantics tableSemantics = tableSemanticsMap.get(argName);
            if (tableSemantics == null) {
                throw new TableRuntimeException("Unknown table argument: " + argName);
            }
            return tableSemantics;
        }

        @Override
        public void clearState(String stateName) {
            final Integer statePos = stateNameToPosMap.get(stateName);
            if (statePos == null) {
                throw new TableRuntimeException("Unknown state entry: " + stateName);
            }
            processTableRunner.clearState(statePos);
        }

        @Override
        public void clearAllState() {
            processTableRunner.clearAllState();
        }

        @Override
        public void clearAllTimers() {
            currentTimeContext().clearAllTimers();
        }

        @Override
        public void clearAll() {
            clearAllState();
            clearAllTimers();
        }

        @Override
        public ChangelogMode getChangelogMode() {
            return changelogMode;
        }

        @VisibleForTesting
        public StateDescriptor<?, ?> getStateDescriptor(String stateName) {
            final Integer statePos = stateNameToPosMap.get(stateName);
            if (statePos == null) {
                throw new TableRuntimeException("Unknown state entry: " + stateName);
            }
            return stateDescriptors[statePos];
        }
    }

    private ReadableInternalTimeContext currentTimeContext() {
        return processTableRunner.isProcessingBroadcast()
                ? broadcastTimeContext
                : internalTimeContext;
    }

    /** Implementation of {@link ProcessTableFunction.OnTimerContext}. */
    @Internal
    public class RunnerOnTimerContext extends RunnerContext
            implements ProcessTableFunction.OnTimerContext {

        @Override
        public @Nullable String currentTimer() {
            final StringData timerName = processTableRunner.getTimerName();
            return timerName == null ? null : timerName.toString();
        }
    }

    // --------------------------------------------------------------------------------------------
    // Instances from table semantics
    // --------------------------------------------------------------------------------------------

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void setTimerServices() {
        if (shouldEnableTimers()) {
            final KeyedStateStore keyedStateStore =
                    getKeyedStateStore().orElseThrow(IllegalStateException::new);
            final MapStateDescriptor<StringData, Long> namedTimersDescriptor =
                    new MapStateDescriptor<>(
                            "internal-named-timers-map",
                            StringDataSerializer.INSTANCE,
                            LongSerializer.INSTANCE);
            namedTimersMapState = keyedStateStore.getMapState(namedTimersDescriptor);
            namedTimerService =
                    getInternalTimerService(
                            "user-named-timers", StringDataSerializer.INSTANCE, (Triggerable) this);
            unnamedTimerService =
                    getInternalTimerService(
                            "user-unnamed-timers",
                            VoidNamespaceSerializer.INSTANCE,
                            (Triggerable) this);
        } else {
            namedTimersMapState = null;
            namedTimerService = null;
            unnamedTimerService = null;
        }
    }

    private void setTimeContext() {
        if (shouldEnableTimers()) {
            internalTimeContext =
                    new WritableInternalTimeContext(
                            getKeyedStateBackend(),
                            namedTimersMapState,
                            namedTimerService,
                            unnamedTimerService);
        } else {
            internalTimeContext = new ReadableInternalTimeContext();
        }
        broadcastTimeContext = new BroadcastInternalTimeContext();
    }

    private void setCollectors() {
        final int tableCount = tableSemantics.size();
        if (tableCount == 0
                || tableSemantics.stream().anyMatch(RuntimeTableSemantics::passColumnsThrough)) {
            assert tableCount <= 1;
            // Collect from table event with all input columns (potentially none)
            evalCollector = new PassAllCollector(output, changelogMode, 1);
        } else {
            // Collect from table event with partition keys for each table
            evalCollector = new PassPartitionKeysCollector(output, changelogMode, tableSemantics);
        }

        if (hasBroadcastTables()) {
            evalCollector =
                    new BroadcastEvalCollector(
                            output,
                            changelogMode,
                            evalCollector,
                            processTableRunner::isProcessingBroadcast);
        }

        // Collect with partition keys for each table but from timer events which only contains the
        // key, so passing all columns is the right strategy. Broadcast tables have no partition
        // keys.
        onTimerCollector =
                new PassAllCollector(output, changelogMode, getMainTableSemantics().size());
    }

    private void setStateDescriptors() {
        final StateDescriptor<?, ?>[] stateDescriptors = new StateDescriptor[stateInfos.size()];
        for (int i = 0; i < stateInfos.size(); i++) {
            final RuntimeStateInfo stateInfo = stateInfos.get(i);
            final DataType dataType = stateInfo.getDataType();
            final LogicalType type = dataType.getLogicalType();
            final String stateName = stateInfo.getStateName();

            if (stateInfo.isBroadcast()) {
                stateDescriptors[i] = createBroadcastStateDescriptor(stateName, dataType);
                continue;
            }

            final StateDescriptor<?, ?> stateDescriptor;
            if (DataViewUtils.isDataView(type, ListView.class)) {
                final CollectionDataType arrayDataType =
                        (CollectionDataType) dataType.getChildren().get(0);
                final DataType elementDataType = arrayDataType.getElementDataType();
                stateDescriptor =
                        new ListStateDescriptor<>(
                                stateName, ExternalSerializer.of(elementDataType));
            } else if (DataViewUtils.isDataView(type, MapView.class)) {
                final KeyValueDataType mapDataType =
                        (KeyValueDataType) dataType.getChildren().get(0);
                final DataType keyDataType = mapDataType.getKeyDataType();
                final DataType valueDataType = mapDataType.getValueDataType();
                stateDescriptor =
                        new MapStateDescriptor<>(
                                stateName,
                                ExternalSerializer.of(keyDataType),
                                ExternalSerializer.of(valueDataType));
            } else if (DataViewUtils.isDataView(type, ValueView.class)) {
                final DataType valueDataType = dataType.getChildren().get(0);
                stateDescriptor =
                        new ValueStateDescriptor<>(stateName, ExternalSerializer.of(valueDataType));
            } else {
                stateDescriptor =
                        new ValueStateDescriptor<>(stateName, InternalSerializers.create(type));
            }

            final StateTtlConfig ttlConfig =
                    StateConfigUtil.createTtlConfig(stateInfo.getTimeToLive());
            if (ttlConfig.isEnabled()) {
                stateDescriptor.enableTimeToLive(ttlConfig);
            }
            stateDescriptors[i] = stateDescriptor;
        }
        this.stateDescriptors = stateDescriptors;
    }

    private static MapStateDescriptor<?, ?> createBroadcastStateDescriptor(
            String stateName, DataType dataType) {
        final LogicalType type = dataType.getLogicalType();
        if (DataViewUtils.isDataView(type, MapView.class)) {
            final KeyValueDataType mapDataType = (KeyValueDataType) dataType.getChildren().get(0);
            return new MapStateDescriptor<>(
                    stateName,
                    ExternalSerializer.of(mapDataType.getKeyDataType()),
                    ExternalSerializer.of(mapDataType.getValueDataType()));
        } else if (DataViewUtils.isDataView(type, ValueView.class)) {
            // A single value is stored as the only entry of the broadcast state
            return new MapStateDescriptor<>(
                    stateName,
                    VoidNamespaceSerializer.INSTANCE,
                    ExternalSerializer.of(dataType.getChildren().get(0)));
        } else if (DataViewUtils.isDataView(type, ListView.class)) {
            throw new IllegalStateException("List views are not supported for broadcast state.");
        } else {
            return new MapStateDescriptor<>(
                    stateName, VoidNamespaceSerializer.INSTANCE, InternalSerializers.create(type));
        }
    }

    private void setStateHandles() throws Exception {
        final StateHandle[] stateHandles = new StateHandle[stateDescriptors.length];
        final List<String> keyedStateNames = new ArrayList<>();
        for (int i = 0; i < stateDescriptors.length; i++) {
            final RuntimeStateInfo stateInfo = stateInfos.get(i);
            // The kind must be derived from the declared type, not the descriptor, because both
            // eager value state and value views use a ValueStateDescriptor.
            final LogicalType type = stateInfo.getDataType().getLogicalType();
            final StateHandle.Kind kind = deriveStateKind(type);
            final State stateHandle;
            if (stateInfo.isBroadcast()) {
                stateHandle = createBroadcastStateHandle(stateInfo.getStateName(), kind, i);
            } else {
                stateHandle = createKeyedStateHandle(i);
                keyedStateNames.add(stateInfo.getStateName());
            }
            // Hash function and equaliser are only used by eager value state to reduce state
            // updates; views access state lazily and don't need them.
            final boolean isEagerValue = kind == StateHandle.Kind.EAGER_VALUE;
            final HashFunction hashFunction = isEagerValue ? stateHashCode[i] : null;
            final RecordEqualiser equaliser = isEagerValue ? stateEquals[i] : null;
            stateHandles[i] =
                    new StateHandle(
                            stateInfo.getStateName(),
                            kind,
                            stateInfo.isBroadcast(),
                            stateDescriptors[i].getTtlConfig().isEnabled(),
                            stateHandle,
                            hashFunction,
                            equaliser);
        }
        this.stateHandles = stateHandles;
        this.keyedStateNames = keyedStateNames;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private State createBroadcastStateHandle(String stateName, StateHandle.Kind kind, int pos)
            throws Exception {
        final BroadcastState broadcastState =
                getOperatorStateBackend()
                        .getBroadcastState((MapStateDescriptor<?, ?>) stateDescriptors[pos]);
        switch (kind) {
            case MAP_VIEW:
                return new BroadcastMapState<>(
                        stateName, broadcastState, processTableRunner::isProcessingBroadcast);
            case VALUE_VIEW:
            case EAGER_VALUE:
                return new BroadcastValueState<>(
                        stateName, broadcastState, processTableRunner::isProcessingBroadcast);
            default:
                throw new IllegalStateException("Unsupported kind for broadcast state: " + kind);
        }
    }

    private State createKeyedStateHandle(int pos) {
        final KeyedStateStore keyedStateStore =
                getKeyedStateStore().orElseThrow(IllegalStateException::new);
        final StateDescriptor<?, ?> stateDescriptor = stateDescriptors[pos];
        final State stateHandle;
        if (stateDescriptor instanceof ValueStateDescriptor) {
            stateHandle = keyedStateStore.getState((ValueStateDescriptor<?>) stateDescriptor);
        } else if (stateDescriptor instanceof ListStateDescriptor) {
            stateHandle = keyedStateStore.getListState((ListStateDescriptor<?>) stateDescriptor);
        } else if (stateDescriptor instanceof MapStateDescriptor) {
            stateHandle = keyedStateStore.getMapState((MapStateDescriptor<?, ?>) stateDescriptor);
        } else {
            throw new IllegalStateException("Unknown state descriptor:" + stateDescriptor);
        }
        return stateHandle;
    }

    private static StateHandle.Kind deriveStateKind(LogicalType type) {
        if (DataViewUtils.isDataView(type, ListView.class)) {
            return StateHandle.Kind.LIST_VIEW;
        } else if (DataViewUtils.isDataView(type, MapView.class)) {
            return StateHandle.Kind.MAP_VIEW;
        } else if (DataViewUtils.isDataView(type, ValueView.class)) {
            return StateHandle.Kind.VALUE_VIEW;
        }
        return StateHandle.Kind.EAGER_VALUE;
    }

    private boolean hasBroadcastTables() {
        return tableSemantics.stream().anyMatch(RuntimeTableSemantics::hasBroadcastSemantics);
    }

    /** Returns tables with row or set semantics, i.e. all tables except broadcast tables. */
    private List<RuntimeTableSemantics> getMainTableSemantics() {
        return tableSemantics.stream()
                .filter(t -> !t.hasBroadcastSemantics())
                .collect(Collectors.toList());
    }

    private boolean shouldEmitRowtime() {
        return !tableSemantics.isEmpty()
                && tableSemantics.stream().allMatch(input -> input.timeColumn() != -1);
    }

    private boolean shouldEnableTimers() {
        final List<RuntimeTableSemantics> mainTableSemantics = getMainTableSemantics();
        return !mainTableSemantics.isEmpty()
                && mainTableSemantics.stream()
                        .allMatch(t -> t.hasSetSemantics() && !t.passColumnsThrough());
    }
}
