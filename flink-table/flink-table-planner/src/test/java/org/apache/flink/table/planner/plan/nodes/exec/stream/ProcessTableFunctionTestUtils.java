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

package org.apache.flink.table.planner.plan.nodes.exec.stream;

import org.apache.flink.api.java.tuple.Tuple1;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.table.annotation.ArgumentHint;
import org.apache.flink.table.annotation.ArgumentTrait;
import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.StateHint;
import org.apache.flink.table.annotation.StateKind;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.TableRuntimeException;
import org.apache.flink.table.api.dataview.ListView;
import org.apache.flink.table.api.dataview.MapView;
import org.apache.flink.table.api.dataview.ValueView;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.ChangelogFunction;
import org.apache.flink.table.functions.ProcessTableFunction;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.functions.TableSemantics;
import org.apache.flink.table.runtime.operators.process.AbstractProcessTableOperator.RunnerContext;
import org.apache.flink.table.test.program.SourceTestStep;
import org.apache.flink.table.types.inference.StateTypeStrategy;
import org.apache.flink.table.types.inference.StaticArgument;
import org.apache.flink.table.types.inference.StaticArgumentTrait;
import org.apache.flink.table.types.inference.TypeInference;
import org.apache.flink.types.ColumnList;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.apache.flink.types.variant.Variant;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.Period;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.apache.flink.table.annotation.ArgumentTrait.BROADCAST_SEMANTIC_TABLE;
import static org.apache.flink.table.annotation.ArgumentTrait.IGNORE_RETRACTIONS;
import static org.apache.flink.table.annotation.ArgumentTrait.NOTIFY_STATEFUL_SETS;
import static org.apache.flink.table.annotation.ArgumentTrait.OPTIONAL_PARTITION_BY;
import static org.apache.flink.table.annotation.ArgumentTrait.PASS_COLUMNS_THROUGH;
import static org.apache.flink.table.annotation.ArgumentTrait.REQUIRE_FULL_DELETE;
import static org.apache.flink.table.annotation.ArgumentTrait.REQUIRE_ON_TIME;
import static org.apache.flink.table.annotation.ArgumentTrait.REQUIRE_UPDATE_BEFORE;
import static org.apache.flink.table.annotation.ArgumentTrait.ROW_SEMANTIC_TABLE;
import static org.apache.flink.table.annotation.ArgumentTrait.SET_SEMANTIC_TABLE;
import static org.apache.flink.table.annotation.ArgumentTrait.SUPPORT_UPDATES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Testing functions for {@link ProcessTableFunction}. */
@SuppressWarnings("unused")
public class ProcessTableFunctionTestUtils {

    public static final String BASIC_VALUES =
            "CREATE VIEW t AS SELECT * FROM "
                    + "(VALUES ('Bob', 12), ('Alice', 42)) AS T(name, score)";

    public static final List<String> MULTI_VALUES_SOURCE_SCHEMA =
            List.of("name STRING", "score INT");
    public static final SourceTestStep MULTI_VALUES_SOURCE =
            SourceTestStep.newBuilder("t")
                    .addSchema(MULTI_VALUES_SOURCE_SCHEMA)
                    .addOption("changelog-mode", "I")
                    .producedBeforeRestore(Row.of("Bob", 12), Row.of("Alice", 42))
                    .producedAfterRestore(
                            Row.of("Bob", 99), Row.of("Bob", 100), Row.of("Alice", 400))
                    .build();

    public static final String MULTI_VALUES =
            "CREATE VIEW t AS SELECT * FROM "
                    + "(VALUES ('Bob', 12), ('Alice', 42), ('Bob', 99), ('Bob', 100), ('Alice', 400)) AS T(name, score)";

    public static final String CITY_VALUES =
            "CREATE VIEW city AS SELECT * FROM "
                    + "(VALUES ('Bob', 'London'), ('Alice', 'Berlin'), ('Charly', 'Paris')) AS T(name, city)";

    public static final String UPDATING_VALUES =
            "CREATE VIEW t AS SELECT name, COUNT(*) FROM "
                    + "(VALUES ('Bob', 12), ('Alice', 42), ('Bob', 14)) AS T(name, score) "
                    + "GROUP BY name";

    public static final List<String> TIMED_SOURCE_SCHEMA =
            List.of(
                    "name STRING",
                    "score INT",
                    "ts TIMESTAMP_LTZ(3)",
                    "WATERMARK FOR ts AS ts - INTERVAL '0.001' SECOND");

    public static final SourceTestStep TIMED_SOURCE =
            SourceTestStep.newBuilder("t")
                    .addSchema(TIMED_SOURCE_SCHEMA)
                    .producedValues(
                            Row.of("Bob", 1, Instant.ofEpochMilli(0)),
                            Row.of("Alice", 1, Instant.ofEpochMilli(1)),
                            Row.of("Bob", 2, Instant.ofEpochMilli(2)),
                            Row.of("Bob", 3, Instant.ofEpochMilli(3)),
                            Row.of("Bob", 4, Instant.ofEpochMilli(4)),
                            Row.of("Bob", 5, Instant.ofEpochMilli(5)),
                            Row.of("Bob", 6, Instant.ofEpochMilli(6)))
                    .build();

    public static final SourceTestStep TIMED_SOURCE_LATE_EVENTS =
            SourceTestStep.newBuilder("t")
                    .addSchema(TIMED_SOURCE_SCHEMA)
                    .producedValues(
                            Row.of("Bob", 1, Instant.ofEpochMilli(0)),
                            Row.of("Alice", 1, Instant.ofEpochMilli(1)),
                            Row.of("Bob", 2, Instant.ofEpochMilli(99999)),
                            Row.of("Bob", 3, Instant.ofEpochMilli(3)),
                            Row.of("Bob", 4, Instant.ofEpochMilli(4)))
                    .build();

    public static final SourceTestStep TIMED_SOURCE_LATE_EVENTS_LARGE =
            SourceTestStep.newBuilder("t_large")
                    .addSchema(
                            "name STRING",
                            "score INT",
                            "ts TIMESTAMP_LTZ(3)",
                            "WATERMARK FOR ts AS ts - INTERVAL '0.010' SECOND")
                    .producedValues(
                            Row.of("Bob", 1, Instant.ofEpochMilli(0)),
                            Row.of("Alice", 1, Instant.ofEpochMilli(1)),
                            Row.of("Bob", 2, Instant.ofEpochMilli(3)),
                            Row.of("Bob", 3, Instant.ofEpochMilli(3)),
                            Row.of("Bob", 4, Instant.ofEpochMilli(5)),
                            Row.of("Alice", 2, Instant.ofEpochMilli(19)),
                            // Late event
                            Row.of("Alice", 3, Instant.ofEpochMilli(1)),
                            Row.of("Bob", 5, Instant.ofEpochMilli(10)),
                            Row.of("Bob", 6, Instant.ofEpochMilli(12)),
                            Row.of("Bob", 7, Instant.ofEpochMilli(22)))
                    .build();

    /**
     * Rules for broadcast state. The names don't overlap with {@link #MULTI_VALUES} and {@link
     * #CITY_VALUES}. Thus, results are deterministic independent of the order in which main and
     * broadcast tables are processed.
     */
    public static final String BROADCAST_RULES_VALUES =
            "CREATE VIEW rules AS SELECT * FROM "
                    + "(VALUES ('Dave', 3), ('Eve', 4)) AS T(name, weight)";

    /** Rules for broadcast state with time attribute. */
    public static final SourceTestStep TIMED_BROADCAST_RULES_SOURCE =
            SourceTestStep.newBuilder("rules")
                    .addSchema(
                            "name STRING",
                            "weight INT",
                            "ts TIMESTAMP_LTZ(3)",
                            "WATERMARK FOR ts AS ts - INTERVAL '0.001' SECOND")
                    .producedValues(
                            Row.of("Dave", 3, Instant.ofEpochMilli(2)),
                            Row.of("Eve", 4, Instant.ofEpochMilli(5)))
                    .build();

    /**
     * Rules for broadcast state that are only available before restore. The watermark declaration
     * is not required by the function but enables waiting for emitted rows in restore tests.
     */
    public static final SourceTestStep BROADCAST_RULES_SOURCE =
            SourceTestStep.newBuilder("rules")
                    .addSchema(
                            "name STRING",
                            "weight INT",
                            "ts TIMESTAMP_LTZ(3)",
                            "WATERMARK FOR ts AS ts")
                    .producedBeforeRestore(
                            Row.of("Bob", 1, Instant.ofEpochMilli(0)),
                            Row.of("Alice", 2, Instant.ofEpochMilli(1)),
                            Row.of("Bob", 10, Instant.ofEpochMilli(2)))
                    .build();

    /**
     * Main table for broadcast state. The row before restore is a marker for {@link
     * BroadcastStateFunction} such that its output doesn't depend on the order in which main and
     * broadcast tables are processed.
     */
    public static final SourceTestStep BROADCAST_RESTORE_SOURCE =
            SourceTestStep.newBuilder("t")
                    .addSchema(TIMED_SOURCE_SCHEMA)
                    .producedBeforeRestore(Row.of("Bob", -1, Instant.ofEpochMilli(0)))
                    .producedAfterRestore(
                            Row.of("Bob", 99, Instant.ofEpochMilli(1)),
                            Row.of("Alice", 42, Instant.ofEpochMilli(2)),
                            Row.of("Charly", 7, Instant.ofEpochMilli(3)))
                    .build();

    /** Corresponds to {@link AppendProcessTableFunctionBase}. */
    public static final List<String> BASE_SINK_SCHEMA = List.of("`out` STRING");

    /** Corresponds to {@link AppendProcessTableFunctionBase}. */
    public static final List<String> TIMED_BASE_SINK_SCHEMA =
            List.of("`out` STRING", "`rowtime` TIMESTAMP_LTZ(3)");

    /** Corresponds to {@link AppendProcessTableFunctionBase}. */
    public static final List<String> KEYED_TIMED_BASE_SINK_SCHEMA =
            List.of("`name` STRING", "`out` STRING", "`rowtime` TIMESTAMP_LTZ(3)");

    /** Corresponds to {@link AppendProcessTableFunctionBase}. */
    public static final List<String> KEYED_BASE_SINK_SCHEMA =
            List.of("`name` STRING", "`out` STRING");

    /** Corresponds to {@link AppendProcessTableFunctionBase}. */
    public static final List<String> MULTI_BASE_SINK_SCHEMA =
            List.of("`name` STRING", "`name0` STRING", "`out` STRING");

    /** Corresponds to {@link AppendProcessTableFunctionBase}. */
    public static final List<String> TIMED_MULTI_BASE_SINK_SCHEMA =
            List.of(
                    "`name` STRING",
                    "`name0` STRING",
                    "`out` STRING",
                    "`rowtime` TIMESTAMP_LTZ(3)");

    /** Corresponds to {@link AppendProcessTableFunctionBase}. */
    public static final List<String> PASS_THROUGH_BASE_SINK_SCHEMA =
            List.of("`name` STRING", "`score` INT", "`out` STRING");

    /** Testing function. */
    public static class AtomicTypeWrappingFunction extends ProcessTableFunction<Integer> {
        public void eval(@ArgumentHint(SET_SEMANTIC_TABLE) Row r) {
            collect(r.getFieldAs(1));
        }
    }

    /** Testing function. */
    @DataTypeHint("ROW<>")
    public static class EmptyOutputFunction extends ProcessTableFunction<Row> {
        public void eval(@ArgumentHint(SET_SEMANTIC_TABLE) Row r) {
            collect(Row.of());
        }
    }

    /** Testing function with an empty output and no pass-through columns. */
    @DataTypeHint("ROW<>")
    public static class EmptyOutputRowSemanticFunction extends ProcessTableFunction<Row> {
        public void eval(@ArgumentHint(ROW_SEMANTIC_TABLE) Row r) {
            collect(Row.of());
        }
    }

    @DataTypeHint("ROW<`out` STRING>")
    public abstract static class AppendProcessTableFunctionBase extends ProcessTableFunction<Row> {
        protected void collectObjects(Object... objects) {
            // Row.toString is useful because it can handle all common objects,
            // but we use '{}' to indicate that this is a custom string output.
            final String asString = Row.of(objects).toString();
            final String objectsAsString = asString.substring(3, asString.length() - 1);
            collect(Row.of("{" + objectsAsString + "}"));
        }

        protected void collectEvalEvent(TimeContext<Long> timeCtx, Row r) {
            collectObjects(
                    String.format(
                            "Processing input row %s at time %s watermark %s",
                            r, timeCtx.time(), timeCtx.currentWatermark()));
        }

        protected void collectOnTimerEvent(OnTimerContext ctx) {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);
            collectObjects(
                    String.format(
                            "Timer %s fired at time %s watermark %s",
                            ctx.currentTimer(), timeCtx.time(), timeCtx.currentWatermark()));
        }

        protected void collectCreateTimer(TimeContext<Long> timeCtx, String name, long time) {
            collectObjects(
                    String.format(
                            "Registering timer %s for %s at time %s watermark %s",
                            name, time, timeCtx.time(), timeCtx.currentWatermark()));
            timeCtx.registerOnTime(name, time);
        }

        protected void collectCreateTimer(TimeContext<Long> timeCtx, long time) {
            collectObjects(
                    String.format(
                            "Registering timer for %s at time %s watermark %s",
                            time, timeCtx.time(), timeCtx.currentWatermark()));
            timeCtx.registerOnTime(time);
        }

        protected void collectClearTimer(TimeContext<Long> timeCtx, String name) {
            collectObjects(
                    String.format(
                            "Clearing timer %s at time %s watermark %s",
                            name, timeCtx.time(), timeCtx.currentWatermark()));
            timeCtx.clearTimer(name);
        }

        protected void collectClearTimer(TimeContext<Long> timeCtx, long time) {
            collectObjects(
                    String.format(
                            "Clearing timer %s at time %s watermark %s",
                            time, timeCtx.time(), timeCtx.currentWatermark()));
            timeCtx.clearTimer(time);
        }

        protected void collectClearAllTimers(TimeContext<Long> timeCtx) {
            collectObjects(
                    String.format(
                            "Clearing all timers at time %s watermark %s",
                            timeCtx.time(), timeCtx.currentWatermark()));
            timeCtx.clearAllTimers();
        }
    }

    /** Testing function. */
    public static class NoSystemArgsTableFunction extends AppendProcessTableFunctionBase {
        public TypeInference getTypeInference(DataTypeFactory typeFactory) {
            return TypeInference.newBuilder()
                    .disableSystemArguments(true)
                    .staticArguments(
                            StaticArgument.table(
                                    "r", Row.class, false, EnumSet.of(StaticArgumentTrait.TABLE)),
                            StaticArgument.scalar("i", DataTypes.INT(), false))
                    .outputTypeStrategy(
                            callContext ->
                                    Optional.of(
                                            DataTypes.ROW(
                                                            DataTypes.FIELD(
                                                                    "out",
                                                                    DataTypes.STRING().notNull()))
                                                    .notNull()))
                    .build();
        }

        public void eval(@ArgumentHint(ArgumentTrait.ROW_SEMANTIC_TABLE) Row r, Integer i) {
            collectObjects(r, i);
        }
    }

    /** Testing function. */
    public static class NoSystemArgsScalarFunction extends AppendProcessTableFunctionBase {
        public TypeInference getTypeInference(DataTypeFactory typeFactory) {
            return TypeInference.newBuilder()
                    .disableSystemArguments(true)
                    .staticArguments(StaticArgument.scalar("i", DataTypes.INT(), false))
                    .outputTypeStrategy(
                            callContext ->
                                    Optional.of(
                                            DataTypes.ROW(
                                                            DataTypes.FIELD(
                                                                    "out",
                                                                    DataTypes.STRING().notNull()))
                                                    .notNull()))
                    .build();
        }

        public void eval(Integer i) {
            collectObjects(i);
        }
    }

    /** Testing function. */
    public static class ScalarArgsFunction extends AppendProcessTableFunctionBase {
        public void eval(Integer i, Boolean b) {
            collectObjects(i, b);
        }
    }

    /** Testing function. */
    public static class RowSemanticTableFunction extends AppendProcessTableFunctionBase {
        public void eval(@ArgumentHint(ArgumentTrait.ROW_SEMANTIC_TABLE) Row r, Integer i) {
            collectObjects(r, i);
        }
    }

    /** Testing function. */
    public static class TypedRowSemanticTableFunction extends AppendProcessTableFunctionBase {
        public void eval(@ArgumentHint(ArgumentTrait.ROW_SEMANTIC_TABLE) User u, Integer i) {
            collectObjects(u, i);
        }
    }

    /** Testing function. */
    public static class SetSemanticTableFunction extends AppendProcessTableFunctionBase {
        public void eval(@ArgumentHint(SET_SEMANTIC_TABLE) Row r, Integer i) {
            collectObjects(r, i);
        }
    }

    /** Testing function. */
    public static class TypedSetSemanticTableFunction extends AppendProcessTableFunctionBase {
        public void eval(@ArgumentHint(SET_SEMANTIC_TABLE) User u, Integer i) {
            collectObjects(u, i);
        }
    }

    /** Testing function. */
    public static class PojoArgsFunction extends AppendProcessTableFunctionBase {
        public void eval(@ArgumentHint(ROW_SEMANTIC_TABLE) User input, User scalar) {
            collectObjects(input, scalar);
        }
    }

    /** Testing function. */
    public static class EmptyArgFunction extends AppendProcessTableFunctionBase {
        public void eval() {
            collectObjects("empty");
        }
    }

    /** Testing function. */
    public static class IntervalDayArgFunction extends AppendProcessTableFunctionBase {
        public void eval(Duration d) {
            collectObjects(d);
        }
    }

    /** Testing function. */
    public static class IntervalYearArgFunction extends AppendProcessTableFunctionBase {
        public void eval(Period p) {
            collectObjects(p);
        }
    }

    /** Testing function. */
    public static class RowSemanticTablePassThroughFunction extends AppendProcessTableFunctionBase {
        public void eval(
                @ArgumentHint({ROW_SEMANTIC_TABLE, PASS_COLUMNS_THROUGH}) Row r, Integer i) {
            collectObjects(r, i);
        }
    }

    /**
     * Same as {@link RowSemanticTablePassThroughFunction} but with the scalar argument before the
     * pass-through table.
     */
    public static class ScalarBeforeRowSemanticTablePassThroughFunction
            extends AppendProcessTableFunctionBase {
        public void eval(
                Integer i, @ArgumentHint({ROW_SEMANTIC_TABLE, PASS_COLUMNS_THROUGH}) Row r) {
            collectObjects(r, i);
        }
    }

    /** Testing function. */
    public static class SetSemanticTablePassThroughFunction extends AppendProcessTableFunctionBase {
        public void eval(
                @ArgumentHint({SET_SEMANTIC_TABLE, PASS_COLUMNS_THROUGH}) Row r, Integer i) {
            collectObjects(r, i);
        }
    }

    /** Testing function. */
    public static class SetSemanticTableUpdatingArgFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @ArgumentHint({SET_SEMANTIC_TABLE, OPTIONAL_PARTITION_BY, SUPPORT_UPDATES}) Row r) {
            collectObjects(
                    r,
                    toModeSummary(
                            ctx.tableSemanticsFor("r")
                                    .changelogMode()
                                    .orElseThrow(IllegalStateException::new)));
        }
    }

    /** Testing function that fails if it receives an UPDATE_BEFORE or DELETE row. */
    public static class RowSemanticTableIgnoreRetractionsArgFunction
            extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @ArgumentHint({ROW_SEMANTIC_TABLE, SUPPORT_UPDATES, IGNORE_RETRACTIONS}) Row r) {
            if (r.getKind() == RowKind.UPDATE_BEFORE || r.getKind() == RowKind.DELETE) {
                throw new IllegalStateException("Unexpected retraction: " + r);
            }
            collectObjects(
                    r,
                    toModeSummary(
                            ctx.tableSemanticsFor("r")
                                    .changelogMode()
                                    .orElseThrow(IllegalStateException::new)));
        }
    }

    /** Testing function. */
    public static class SetSemanticTableRetractArgFunction extends AppendProcessTableFunctionBase {
        public void eval(
                @ArgumentHint({SET_SEMANTIC_TABLE, SUPPORT_UPDATES, REQUIRE_UPDATE_BEFORE}) Row r) {
            collectObjects(r);
        }
    }

    /** Testing function. */
    public static class SetSemanticTableFullDeletesArgFunction
            extends AppendProcessTableFunctionBase {
        public void eval(
                @ArgumentHint({SET_SEMANTIC_TABLE, SUPPORT_UPDATES, REQUIRE_FULL_DELETE}) Row r) {
            collectObjects(r);
        }
    }

    /** Testing function. */
    public static class SetSemanticTableOptionalPartitionFunction
            extends AppendProcessTableFunctionBase {
        public void eval(
                @ArgumentHint({SET_SEMANTIC_TABLE, OPTIONAL_PARTITION_BY}) Row r, Integer i) {
            collectObjects(r, i);
        }
    }

    /** Testing function. */
    public static class ContextFunction extends AppendProcessTableFunctionBase {
        public void eval(Context ctx, @ArgumentHint(SET_SEMANTIC_TABLE) Row r, String s) {
            final TableSemantics semantics = ctx.tableSemanticsFor("r");
            collectObjects(
                    r,
                    s,
                    semantics.partitionByColumns(),
                    semantics.changelogMode().orElse(null),
                    semantics.dataType());
        }
    }

    /** Testing function. */
    public static class PojoStateFunction extends AppendProcessTableFunctionBase {
        public void eval(@StateHint Score s, @ArgumentHint(SET_SEMANTIC_TABLE) Row r) {
            collectObjects(s, r);
            if (r.getFieldAs("name").equals("Bob")) {
                s.s = r.getFieldAs("name");
            }
            if (s.i == null) {
                s.i = 0;
            } else {
                s.i++;
            }
        }
    }

    /** Testing function. */
    public static class PojoWithDefaultStateFunction extends AppendProcessTableFunctionBase {
        public void eval(@StateHint ScoreWithDefaults s, @ArgumentHint(SET_SEMANTIC_TABLE) Row r) {
            collectObjects(s, r);
            if (r.getFieldAs("name").equals("Bob")) {
                s.s = r.getFieldAs("name");
            }
            if (s.i == 99) {
                s.i = 0;
            } else {
                s.i++;
            }
        }
    }

    /** Testing function. */
    public static class MultiStateFunction extends AppendProcessTableFunctionBase {
        public void eval(
                @StateHint(type = @DataTypeHint("ROW<i INT>")) Row s1,
                @StateHint(type = @DataTypeHint("ROW<s STRING>")) Row s2,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row r) {
            collectObjects(s1, s2, r);
            Integer i = s1.<Integer>getFieldAs("i");
            if (i == null) {
                i = 0;
            }
            s1.setField("i", i + 1);
            s2.setField("s", i.toString());
        }
    }

    /** Testing function. */
    public static class ClearStateFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @StateHint ScoreWithDefaults s,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row r) {
            collectObjects(s, r);
            if (r.getFieldAs("name").equals("Bob") && s.i == 100) {
                ctx.clearState("s");
            } else {
                s.i++;
            }
        }
    }

    /** Testing function. */
    public static class TimeToLiveStateFunction extends ProcessTableFunction<String> {
        public void eval(
                Context ctx,
                @StateHint(type = @DataTypeHint("ROW<emitted BOOLEAN>")) Row s0,
                @StateHint(ttl = "5 days") Score s1,
                @StateHint(ttl = "0") Score s2,
                @StateHint Score s3,
                @ArgumentHint({SET_SEMANTIC_TABLE, OPTIONAL_PARTITION_BY}) Row r) {
            final RunnerContext internalContext = (RunnerContext) ctx;
            if (s0.getFieldAs("emitted") == null) {
                collect(
                        String.format(
                                "s1=%s, s2=%s, s3=%s",
                                internalContext.getStateDescriptor("s1").getTtlConfig(),
                                internalContext.getStateDescriptor("s2").getTtlConfig(),
                                internalContext.getStateDescriptor("s3").getTtlConfig()));
                s0.setField("emitted", true);
            }
        }
    }

    /** Testing function. */
    public static class DescriptorFunction extends AppendProcessTableFunctionBase {
        public void eval(
                ColumnList columnList1,
                @ArgumentHint(isOptional = true) ColumnList columnList2,
                @DataTypeHint("DESCRIPTOR NOT NULL") ColumnList columnList3) {
            collectObjects(columnList1, columnList2, columnList3);
        }
    }

    /** Testing function. */
    public static class VariantFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Variant variant1,
                @ArgumentHint(isOptional = true) Variant variant2,
                @DataTypeHint("VARIANT NOT NULL") Variant variant3) {
            collectObjects(variant1, variant2, variant3);
        }
    }

    /** Testing function. */
    public static class VariantStateFunction extends AppendProcessTableFunctionBase {
        public void eval(@StateHint VariantScore s, @ArgumentHint(SET_SEMANTIC_TABLE) Row r) {
            collectObjects(s, r);
            s.v = Variant.newBuilder().of(r.<Integer>getFieldAs("score"));
        }
    }

    /** Testing function. */
    public static class VariantTableArgFunction extends AppendProcessTableFunctionBase {
        public void eval(@ArgumentHint(SET_SEMANTIC_TABLE) Row r) {
            collectObjects(r);
        }
    }

    /** Testing function. */
    public static class RequiredTimeFunction extends AppendProcessTableFunctionBase {
        public void eval(@ArgumentHint({ArgumentTrait.ROW_SEMANTIC_TABLE, REQUIRE_ON_TIME}) Row r) {
            collectObjects(r);
        }
    }

    /** Testing function. */
    public static class TimeConversionsFunction extends AppendProcessTableFunctionBase {
        public void eval(Context ctx, @ArgumentHint({ROW_SEMANTIC_TABLE, REQUIRE_ON_TIME}) Row r) {
            final TimeContext<Long> asLong = ctx.timeContext(Long.class);
            final TimeContext<Instant> asInstant = ctx.timeContext(Instant.class);
            final TimeContext<LocalDateTime> asLocalDateTime = ctx.timeContext(LocalDateTime.class);
            // read
            collectObjects(
                    String.format(
                            "Time (Long: %s, Instant: %s, LocalDateTime: %s), "
                                    + "Watermark (Long: %s, Instant: %s, LocalDateTime: %s)",
                            asLong.time(),
                            asInstant.time(),
                            asLocalDateTime.time(),
                            asLong.currentWatermark(),
                            asInstant.currentWatermark(),
                            asLocalDateTime.currentWatermark()));
        }
    }

    /** Testing function. */
    @SuppressWarnings("SameParameterValue")
    public static class NamedTimersFunction extends AppendProcessTableFunctionBase {
        public void eval(Context ctx, @ArgumentHint({SET_SEMANTIC_TABLE, REQUIRE_ON_TIME}) Row r) {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);

            // For single inputs, the table watermark and current watermark always match
            assertThat(timeCtx.tableWatermark()).isEqualTo(timeCtx.currentWatermark());

            collectEvalEvent(timeCtx, r);

            if (timeCtx.time() == 0) {
                // create
                collectCreateTimer(timeCtx, "timeout1", timeCtx.time() + 1);
                collectCreateTimer(timeCtx, "timeout2", timeCtx.time() + 2);
                collectCreateTimer(timeCtx, "timeout3", timeCtx.time() + 3);
                collectCreateTimer(timeCtx, "timeout4", Long.MAX_VALUE);
                collectCreateTimer(timeCtx, "timeout5", Long.MAX_VALUE);
            }
        }

        public void onTimer(OnTimerContext ctx) {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);
            // Firing timers don't reference a table
            assertThat(timeCtx.tableWatermark()).isNull();
            // read
            collectOnTimerEvent(ctx);
            if (ctx.currentTimer().equals("timeout1")) {
                // replace
                collectCreateTimer(timeCtx, "timeout2", timeCtx.time() + 4);
                // clear
                collectClearTimer(timeCtx, "timeout3");
            } else if (ctx.currentTimer().equals("timeout2")) {
                // clear all
                collectClearAllTimers(timeCtx);
            }
        }
    }

    /** Testing function. */
    @SuppressWarnings("SameParameterValue")
    public static class UnnamedTimersFunction extends AppendProcessTableFunctionBase {
        public void eval(Context ctx, @ArgumentHint({SET_SEMANTIC_TABLE, REQUIRE_ON_TIME}) Row r) {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);

            // For single inputs, the table watermark and current watermark always match
            assertThat(timeCtx.tableWatermark()).isEqualTo(timeCtx.currentWatermark());

            collectEvalEvent(timeCtx, r);

            if (timeCtx.time() == 0) {
                // create
                collectCreateTimer(timeCtx, timeCtx.time() + 1);
                collectCreateTimer(timeCtx, timeCtx.time() + 2);
                collectCreateTimer(timeCtx, Long.MAX_VALUE);
            }
        }

        public void onTimer(OnTimerContext ctx) {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);
            // Firing timers don't reference a table
            assertThat(timeCtx.tableWatermark()).isNull();
            // read
            collectOnTimerEvent(ctx);
            if (timeCtx.time() == 1) {
                // re-create
                collectCreateTimer(timeCtx, timeCtx.time() + 4);
                // clear
                collectClearTimer(timeCtx, 2);
            } else if (timeCtx.time() == 5) {
                // clear all
                collectClearAllTimers(timeCtx);
            }
        }
    }

    /** Testing function. */
    public static class LateTimersFunction extends AppendProcessTableFunctionBase {
        public void eval(Context ctx, @ArgumentHint({SET_SEMANTIC_TABLE, REQUIRE_ON_TIME}) Row r) {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);
            collectEvalEvent(timeCtx, r);
            if (r.getFieldAs("name").equals("Bob")) {
                // Bob registers timers at 0
                collectCreateTimer(timeCtx, "bob", 0L);
                collectCreateTimer(timeCtx, 0L);
            } else {
                // Alice registers timer at 1
                collectCreateTimer(timeCtx, "alice", 1L);
            }
        }

        public void onTimer(OnTimerContext ctx) {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);
            collectOnTimerEvent(ctx);
            if (ctx.currentTimer() != null && ctx.currentTimer().equals("alice")) {
                // register a timer in the past, which should fire immediately
                collectCreateTimer(timeCtx, "alice-again", 0);
            }
        }
    }

    /** Testing function. */
    public static class ScalarArgsTimeFunction extends AppendProcessTableFunctionBase {
        public void eval(Context ctx) {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);
            collectObjects(
                    String.format(
                            "Time %s and watermark %s",
                            timeCtx.time(), timeCtx.currentWatermark()));
        }
    }

    /** Testing function. */
    public static class OptionalPartitionOnTimeFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @ArgumentHint({SET_SEMANTIC_TABLE, OPTIONAL_PARTITION_BY, REQUIRE_ON_TIME}) Row r) {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);
            collectEvalEvent(timeCtx, r);
            if (timeCtx.time() == 0) {
                collectCreateTimer(timeCtx, "t", timeCtx.time() + 1);
            }
        }

        public void onTimer(OnTimerContext ctx) {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);
            collectOnTimerEvent(ctx);
            if (ctx.currentTimer().equals("t")) {
                collectCreateTimer(timeCtx, "again", timeCtx.time() + 1);
            }
        }
    }

    /** Testing function. */
    public static class OptionalOnTimeFunction extends AppendProcessTableFunctionBase {
        public void eval(Context ctx, @ArgumentHint(SET_SEMANTIC_TABLE) Row r) {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);
            collectEvalEvent(timeCtx, r);
            Long wm = timeCtx.currentWatermark();
            // Register at wm+1 to always target the immediate next watermark: the timer fires
            // exactly once per watermark advance, and each new row re-registers the timer for the
            // following watermark step, demonstrating repeated timer re-registration.
            long timer = wm == null || wm < 0 ? 1 : wm + 1;
            collectCreateTimer(timeCtx, "t", timer);
        }

        public void onTimer(OnTimerContext ctx) {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);
            collectOnTimerEvent(ctx);
        }
    }

    /** Testing function. */
    public static class PojoStateTimeFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @StateHint Score s,
                @ArgumentHint({SET_SEMANTIC_TABLE, REQUIRE_ON_TIME}) Row r) {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);
            collectObjects(s, r);
            if (s.i == null) {
                s.i = 1;
                collectCreateTimer(timeCtx, "t", timeCtx.time() + 2);
            } else {
                s.i += 1;
            }
        }

        public void onTimer(OnTimerContext ctx, Score s) {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);
            collectOnTimerEvent(ctx);
            s.i *= 10;
        }
    }

    /**
     * Testing function that declares two state entries but only uses the second one if the {@code
     * mode} argument is 2. The state type strategy of the unused entry returns {@link
     * Optional#empty()}, such that {@code eval()} and {@code onTimer()} are resolved to the
     * overload without a parameter for it. Both overloads count the processed rows and emit the
     * state once at the end of the input.
     */
    public static class OptionalStateFunction extends AppendProcessTableFunctionBase {
        @Override
        public TypeInference getTypeInference(DataTypeFactory typeFactory) {
            final LinkedHashMap<String, StateTypeStrategy> stateStrategies = new LinkedHashMap<>();
            stateStrategies.put(
                    "s1",
                    StateTypeStrategy.of(
                            callContext ->
                                    Optional.of(
                                            DataTypes.ROW(DataTypes.FIELD("i", DataTypes.INT())))));
            stateStrategies.put(
                    "s2",
                    StateTypeStrategy.of(
                            callContext ->
                                    callContext.getArgumentValue(1, Integer.class).orElse(1) == 2
                                            ? Optional.of(
                                                    DataTypes.ROW(
                                                            DataTypes.FIELD(
                                                                    "s", DataTypes.STRING())))
                                            : Optional.empty()));
            return TypeInference.newBuilder()
                    .staticArguments(
                            StaticArgument.table(
                                    "r",
                                    Row.class,
                                    false,
                                    EnumSet.of(
                                            StaticArgumentTrait.SET_SEMANTIC_TABLE,
                                            StaticArgumentTrait.REQUIRE_ON_TIME)),
                            StaticArgument.scalar("mode", DataTypes.INT(), false))
                    .stateTypeStrategies(stateStrategies)
                    .outputTypeStrategy(
                            callContext ->
                                    Optional.of(
                                            DataTypes.ROW(
                                                    DataTypes.FIELD("out", DataTypes.STRING()))))
                    .build();
        }

        public void eval(Context ctx, Row s1, Row r, Integer mode) {
            mutateFirstState(ctx, s1);
        }

        public void eval(Context ctx, Row s1, Row s2, Row r, Integer mode) {
            mutateFirstState(ctx, s1);
            s2.setField("s", String.valueOf(s1.<Integer>getFieldAs("i")));
        }

        public void onTimer(OnTimerContext ctx, Row s1) {
            collectObjects(s1);
        }

        public void onTimer(OnTimerContext ctx, Row s1, Row s2) {
            collectObjects(s1, s2);
        }

        private void mutateFirstState(Context ctx, Row s1) {
            final Integer i = s1.getFieldAs("i");
            if (i == null) {
                ctx.timeContext(Long.class).registerOnTime("end", Long.MAX_VALUE);
                s1.setField("i", 1);
            } else {
                s1.setField("i", i + 1);
            }
        }
    }

    /**
     * Testing function that combines eager value state (a POJO) and a {@link ValueView} and
     * accesses both from eval() and onTimer().
     */
    public static class EagerAndValueViewStateTimeFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @StateHint Score eager,
                @StateHint ValueView<Integer> view,
                @ArgumentHint({SET_SEMANTIC_TABLE, REQUIRE_ON_TIME}) Row r) {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);
            collectObjects(eager, view.getValue(), r);
            if (eager.i == null) {
                eager.i = 1;
                collectCreateTimer(timeCtx, "t", timeCtx.time() + 2);
            } else {
                eager.i += 1;
            }
            final Integer count = view.getValue();
            view.setValue(count == null ? 1 : count + 1);
        }

        public void onTimer(OnTimerContext ctx, Score eager, ValueView<Integer> view) {
            collectOnTimerEvent(ctx);
            // Mutate both eager value state and the value view; the changes must be persisted and
            // visible to the next eval() call. Both are guaranteed to be non-null here because the
            // timer is only registered in the first eval() call, which also initializes them.
            eager.i *= 10;
            view.setValue(view.getValue() + 100);
        }
    }

    /** Testing function. */
    public static class ChainedSendingFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @ArgumentHint({SET_SEMANTIC_TABLE, OPTIONAL_PARTITION_BY, REQUIRE_ON_TIME}) Row r) {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);
            collectEvalEvent(timeCtx, r);
            collectCreateTimer(timeCtx, "t", timeCtx.time() + 1);
        }

        public void onTimer(OnTimerContext ctx) {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);
            collectOnTimerEvent(ctx);
            collectObjects(timeCtx.time());
        }
    }

    /** Testing function. */
    public static class ChainedReceivingFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @ArgumentHint({SET_SEMANTIC_TABLE, OPTIONAL_PARTITION_BY, REQUIRE_ON_TIME}) Row r) {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);
            collectEvalEvent(timeCtx, r);
        }
    }

    /** Testing function. */
    public static class InvalidRowSemanticTableTimersFunction
            extends AppendProcessTableFunctionBase {
        public void eval(Context ctx, @ArgumentHint(ROW_SEMANTIC_TABLE) Row r) {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);
            timeCtx.registerOnTime(42L);
        }
    }

    /** Testing function. */
    public static class InvalidPassThroughTimersFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @ArgumentHint({SET_SEMANTIC_TABLE, PASS_COLUMNS_THROUGH, REQUIRE_ON_TIME}) Row r) {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);
            timeCtx.registerOnTime(42L);
        }
    }

    /** Testing function. */
    public static class OptionalFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx, @ArgumentHint(value = ROW_SEMANTIC_TABLE, isOptional = true) Row r) {
            collectObjects(r);
        }
    }

    /** Testing function. */
    public static class ListStateFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @StateHint ListView<String> s,
                @ArgumentHint({SET_SEMANTIC_TABLE, OPTIONAL_PARTITION_BY}) Row r)
                throws Exception {
            collectObjects(s.getList(), s.getClass().getSimpleName(), r);

            // get
            int count = s.getList().size();

            // create
            s.add(String.valueOf(count));

            // null behavior
            assertThatThrownBy(() -> s.add(null))
                    .isInstanceOf(TableRuntimeException.class)
                    .hasMessageContaining("List views don't support null values.");
            assertThatThrownBy(() -> s.addAll(Arrays.asList("item0", null)))
                    .isInstanceOf(TableRuntimeException.class)
                    .hasMessageContaining("List views don't support null values.");

            // clear
            if (count == 2) {
                ctx.clearState("s");
            }
        }
    }

    /** Testing function. */
    public static class ValueViewFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @StateHint ValueView<Integer> s,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row r)
                throws Exception {
            collectObjects(s.getValue(), s.getClass().getSimpleName(), r);

            // get
            Integer count = s.getValue();
            if (count == null) {
                count = 0;
            }

            // update
            s.setValue(count + 1);

            // clear
            if (count == 2) {
                ctx.clearState("s");
            }
        }
    }

    /** Testing function with a value view of a nested composite type. */
    public static class ComplexValueViewFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @StateHint ValueView<Tuple2<Instant, List<Integer>>> s,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row r)
                throws Exception {
            collectObjects(s.getValue(), s.getClass().getSimpleName(), r);

            // get
            final Tuple2<Instant, List<Integer>> current = s.getValue();
            final List<Integer> scores =
                    current == null ? new ArrayList<>() : new ArrayList<>(current.f1);

            // update
            scores.add(r.getFieldAs("score"));
            s.setValue(Tuple2.of(Instant.ofEpochMilli(scores.size()), scores));
        }
    }

    /** Testing function. */
    public static class MapStateFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @StateHint MapView<String, Integer> s,
                @StateHint(ttl = "0") MapView<String, Integer> withoutTtl,
                @ArgumentHint({SET_SEMANTIC_TABLE, OPTIONAL_PARTITION_BY}) Row r)
                throws Exception {
            final String viewToString =
                    s.getMap().entrySet().stream()
                            .map(Objects::toString)
                            .sorted()
                            .collect(Collectors.joining(", ", "{", "}"));
            collectObjects(viewToString, s.getClass().getSimpleName(), r);

            // get
            final String name = r.getFieldAs("name");
            int count = 1;
            if (s.contains(name)) {
                count = s.get(name);
            }

            // create
            s.put("old" + name, count);
            s.put(name, count + 1);

            // null behavior
            assertThatThrownBy(() -> s.put(null, 42))
                    .isInstanceOf(TableRuntimeException.class)
                    .hasMessageContaining("Map views don't support null keys.");
            final Map<String, Integer> mapWithNull = new HashMap<>();
            mapWithNull.put("key", 42);
            mapWithNull.put(null, 42);
            assertThatThrownBy(() -> s.putAll(mapWithNull))
                    .isInstanceOf(TableRuntimeException.class)
                    .hasMessageContaining("Map views don't support null keys.");
            assertThatThrownBy(() -> s.put("nullValue", null))
                    .isInstanceOf(TableRuntimeException.class)
                    .hasMessageContaining(
                            "Map views don't support null values when state TTL is enabled. Avoid null values or disable state TTL for this state.");
            withoutTtl.put("nullValue", null);
            assertThat(withoutTtl.contains("nullValue")).isTrue();
            assertThat(withoutTtl.get("nullValue")).isNull();

            // clear
            if (count == 2) {
                ctx.clearState("s");
            }
        }
    }

    /** Testing function. */
    public static class NonNullMapStateFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @StateHint MapView<String, Integer> s,
                @ArgumentHint({SET_SEMANTIC_TABLE, OPTIONAL_PARTITION_BY}) Row r)
                throws Exception {
            final String viewToString =
                    s.getMap().entrySet().stream()
                            .map(Objects::toString)
                            .sorted()
                            .collect(Collectors.joining(", ", "{", "}"));
            collectObjects(viewToString, s.getClass().getSimpleName(), r);

            // get
            final String name = r.getFieldAs("name");
            int count = 1;
            if (s.contains(name)) {
                count = s.get(name);
            }

            // create
            s.put("old" + name, count);
            s.put(name, count + 1);

            // clear
            if (count == 2) {
                ctx.clearState("s");
            }
        }
    }

    @DataTypeHint("ROW<name STRING, count BIGINT, mode STRING>")
    public abstract static class ChangelogProcessTableFunctionBase extends ProcessTableFunction<Row>
            implements ChangelogFunction {

        void collectUpdate(Context ctx, Row r) {
            collect(
                    Row.ofKind(
                            r.getKind(),
                            r.getField(0),
                            r.getField(1),
                            toModeSummary(ctx.getChangelogMode())));
        }
    }

    /** Testing function. */
    public static class UpdatingRetractFunction extends ChangelogProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @ArgumentHint({SET_SEMANTIC_TABLE, SUPPORT_UPDATES, REQUIRE_UPDATE_BEFORE}) Row r) {
            collectUpdate(ctx, r);
        }

        @Override
        public ChangelogMode getChangelogMode(ChangelogContext changelogContext) {
            return ChangelogMode.all();
        }
    }

    /** Testing function. */
    public static class UpdatingUpsertFunction extends ChangelogProcessTableFunctionBase {
        public void eval(Context ctx, @ArgumentHint({SET_SEMANTIC_TABLE, SUPPORT_UPDATES}) Row r) {
            collectUpdate(ctx, r);
        }

        @Override
        public ChangelogMode getChangelogMode(ChangelogContext changelogContext) {
            return ChangelogMode.upsert(
                    changelogContext.getRequiredChangelogMode().keyOnlyDeletes());
        }
    }

    /** Testing function that forwards key-only deletes of its input if its output accepts them. */
    public static class UpdatingUpsertKeyOnlyDeletesFunction
            extends ChangelogProcessTableFunctionBase {
        public void eval(Context ctx, @ArgumentHint({SET_SEMANTIC_TABLE, SUPPORT_UPDATES}) Row r) {
            collectUpdate(ctx, r);
        }

        @Override
        public ChangelogMode getChangelogMode(ChangelogContext changelogContext) {
            final ChangelogMode inputMode = changelogContext.getTableChangelogMode(0);
            return ChangelogMode.upsert(
                    inputMode != null
                            && inputMode.keyOnlyDeletes()
                            && changelogContext.getRequiredChangelogMode().keyOnlyDeletes());
        }
    }

    /**
     * Testing function that is itself non-deterministic (isDeterministic() = false). Used to verify
     * that Concern 1 (PTF own non-determinism) is caught by the NDU visitor when downstream
     * requires deterministic output columns.
     */
    public static class NonDeterministicUpdatingRetractFunction extends UpdatingRetractFunction {
        @Override
        public boolean isDeterministic() {
            return false;
        }
    }

    /** Testing function. */
    public static class UpdatingUpsertFullDeletesFunction
            extends ChangelogProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @ArgumentHint({SET_SEMANTIC_TABLE, SUPPORT_UPDATES, REQUIRE_FULL_DELETE}) Row r) {
            collectUpdate(ctx, r);
        }

        @Override
        public ChangelogMode getChangelogMode(ChangelogContext changelogContext) {
            return ChangelogMode.upsert(false);
        }
    }

    /** Testing function. */
    public static class InvalidUpdatingSemanticsFunction extends ChangelogProcessTableFunctionBase {
        public void eval(Context ctx, @ArgumentHint({ROW_SEMANTIC_TABLE, SUPPORT_UPDATES}) Row r) {
            collectUpdate(ctx, r);
        }

        @Override
        public ChangelogMode getChangelogMode(ChangelogContext changelogContext) {
            return ChangelogMode.upsert(false);
        }
    }

    /** Testing function that uses row semantics with retract mode (valid). */
    public static class UpdatingRetractRowSemanticFunction
            extends ChangelogProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @ArgumentHint({ROW_SEMANTIC_TABLE, SUPPORT_UPDATES, REQUIRE_UPDATE_BEFORE}) Row r) {
            collectUpdate(ctx, r);
        }

        @Override
        public ChangelogMode getChangelogMode(ChangelogContext changelogContext) {
            return ChangelogMode.all();
        }
    }

    /** Row-semantic counterpart of {@link NonDeterministicUpdatingRetractFunction}. */
    public static class NonDeterministicUpdatingRetractRowSemanticFunction
            extends UpdatingRetractRowSemanticFunction {
        @Override
        public boolean isDeterministic() {
            return false;
        }
    }

    /** Testing function. */
    public static class InvalidRowKindFunction extends AppendProcessTableFunctionBase {
        public void eval(@ArgumentHint(ROW_SEMANTIC_TABLE) Row r) {
            collect(Row.ofKind(RowKind.DELETE, "invalidate"));
        }
    }

    /** Testing function. */
    public static class MultiInputFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in1,
                @ArgumentHint({SET_SEMANTIC_TABLE, OPTIONAL_PARTITION_BY}) Row in2)
                throws Exception {
            collectObjects(in1, in2);
        }
    }

    /** Testing function. */
    public static class MultiInputWithScalarArgsFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                Map<String, String> m,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in1,
                Integer i,
                @ArgumentHint({SET_SEMANTIC_TABLE, OPTIONAL_PARTITION_BY}) Row in2,
                @DataTypeHint("ROW<b BOOLEAN, s STRING>") Row r)
                throws Exception {
            collectObjects(in1, in2, m, i, r);
        }
    }

    /** Testing function. */
    public static class TimedJoinFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @StateHint Tuple1<Integer> score,
                @StateHint Tuple1<String> city,
                @ArgumentHint({SET_SEMANTIC_TABLE, REQUIRE_ON_TIME}) Row scoreTable,
                @ArgumentHint({SET_SEMANTIC_TABLE, REQUIRE_ON_TIME}) Row cityTable)
                throws Exception {
            final TimeContext<Instant> timeCtx = ctx.timeContext(Instant.class);
            if (scoreTable != null) {
                score.f0 = scoreTable.getFieldAs("score");
                timeCtx.registerOnTime("timeout", timeCtx.time().plusMillis(1000));
            }
            if (cityTable != null) {
                city.f0 = cityTable.getFieldAs("city");
            }
            if (score.f0 != null && city.f0 != null) {
                collect(Row.of(score.f0 + " score in city " + city.f0));
                ctx.clearAllTimers();
            }
        }

        public void onTimer(OnTimerContext ctx, Tuple1<Integer> score, Tuple1<String> city) {
            collect(Row.of("no city found for score " + score.f0));
            score.f0 = null;
        }
    }

    /** Testing function. */
    public static class ClearAllTimersKeepsStateFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @StateHint Tuple1<Integer> count,
                @ArgumentHint({SET_SEMANTIC_TABLE, REQUIRE_ON_TIME}) Row r) {
            final TimeContext<Instant> timeCtx = ctx.timeContext(Instant.class);
            count.f0 = count.f0 == null ? 1 : count.f0 + 1;
            if (count.f0 == 1) {
                timeCtx.registerOnTime("timeout", timeCtx.time().plusMillis(1000));
            } else if (count.f0 == 2) {
                ctx.clearAllTimers();
            }
            collect(Row.of("count " + count.f0));
        }

        public void onTimer(OnTimerContext ctx, Tuple1<Integer> count) {
            collect(Row.of("timeout with count " + count.f0));
        }
    }

    /** Testing function. */
    public static class ClearAllUnnamedTimersPerKeyFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @StateHint ValueView<Integer> count,
                @ArgumentHint({SET_SEMANTIC_TABLE, REQUIRE_ON_TIME}) Row r)
                throws Exception {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);
            final int newCount = count.getValue() == null ? 1 : count.getValue() + 1;
            if (newCount == 1) {
                // All keys register an unnamed timer for the same time
                timeCtx.registerOnTime(1000L);
            } else if (newCount == 2) {
                ctx.clearAllTimers();
            }
            // Written to the state of the current key even after clearing
            count.setValue(newCount);
            collect(Row.of("count " + newCount));
        }

        public void onTimer(OnTimerContext ctx, ValueView<Integer> count) throws Exception {
            collect(Row.of("timeout with count " + count.getValue()));
        }
    }

    /**
     * Implements a custom join that acts like kind of an outer join and never produces deletions.
     * Both the score and city can change at any time. The join will output an update if a matching
     * pair could be found.
     */
    @DataTypeHint("ROW<out STRING>")
    public static class UpdatingJoinFunction extends ProcessTableFunction<Row>
            implements ChangelogFunction {
        public void eval(
                @StateHint Tuple1<Integer> score,
                @StateHint Tuple1<String> city,
                @ArgumentHint({SET_SEMANTIC_TABLE, SUPPORT_UPDATES}) Row scoreTable,
                @ArgumentHint({SET_SEMANTIC_TABLE, SUPPORT_UPDATES}) Row cityTable)
                throws Exception {
            final boolean wasMatch = isMatch(score, city);
            if (isDelete(scoreTable) || isDelete(cityTable)) {
                if (wasMatch) {
                    collect(Row.ofKind(RowKind.DELETE, (Object) null));
                }
            }

            if (scoreTable != null) {
                apply(score, scoreTable.getFieldAs("score"), scoreTable.getKind());
            }
            if (cityTable != null) {
                apply(city, cityTable.getFieldAs("city"), cityTable.getKind());
            }
            if (isMatch(score, city)) {
                collect(
                        Row.ofKind(
                                wasMatch ? RowKind.UPDATE_AFTER : RowKind.INSERT,
                                "score " + score.f0 + " in city " + city.f0));
            }
        }

        public boolean isDelete(Row r) {
            return r != null && r.getKind() == RowKind.DELETE;
        }

        public boolean isMatch(Tuple1<Integer> score, Tuple1<String> city) {
            return score.f0 != null && city.f0 != null;
        }

        @Override
        public ChangelogMode getChangelogMode(ChangelogContext changelogContext) {
            return ChangelogMode.upsert();
        }

        private static <T> void apply(Tuple1<T> t, T o, RowKind op) {
            if (op == RowKind.INSERT || op == RowKind.UPDATE_AFTER) {
                t.f0 = o;
            } else {
                t.f0 = null;
            }
        }
    }

    /** Captures the order and time how rows enter the function. */
    public static class OrderByFunction extends AppendProcessTableFunctionBase {

        public static class CapturedOrder {
            public List<String> list = new ArrayList<>();
        }

        public void eval(
                Context ctx,
                @StateHint CapturedOrder capturedOrder,
                @ArgumentHint({SET_SEMANTIC_TABLE, OPTIONAL_PARTITION_BY}) Row r) {
            capturedOrder.list.add(r.toString());
            final TimeContext<Instant> timeCtx = ctx.timeContext(Instant.class);
            collectObjects(
                    timeCtx.currentWatermark(),
                    timeCtx.tableWatermark(),
                    timeCtx.time(),
                    capturedOrder.list);
        }
    }

    /** Captures the order and time how rows enter the function from multiple inputs. */
    public static class MultiInputOrderByFunction extends AppendProcessTableFunctionBase {

        public static class CapturedOrder {
            public List<String> list1 = new ArrayList<>();
            public List<String> list2 = new ArrayList<>();
        }

        public void eval(
                Context ctx,
                @StateHint CapturedOrder capturedOrder,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in1,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in2) {
            final TimeContext<Instant> timeCtx = ctx.timeContext(Instant.class);
            if (in1 != null) {
                capturedOrder.list1.add(in1.toString());
                collectObjects(
                        "in1", timeCtx.tableWatermark(), timeCtx.time(), capturedOrder.list1);
            }
            if (in2 != null) {
                capturedOrder.list2.add(in2.toString());
                collectObjects(
                        "in2", timeCtx.tableWatermark(), timeCtx.time(), capturedOrder.list2);
            }
        }
    }

    /** Forces implicit casts on the input. */
    public static class ImplicitCastingFunction extends AppendProcessTableFunctionBase {
        public void eval(@ArgumentHint(ROW_SEMANTIC_TABLE) CastingPojo p, long b) {
            collectObjects(p, b);
        }
    }

    /** Testing function with non default conversion class. */
    public static class RowDataRowSemanticTableFunction extends AppendProcessTableFunctionBase {
        public void eval(@ArgumentHint(ROW_SEMANTIC_TABLE) RowData input) {
            collectObjects("Hello " + input.getString(0) + "!");
        }
    }

    // --------------------------------------------------------------------------------------------
    // Helpers
    // --------------------------------------------------------------------------------------------

    /** POJO for typed tables. */
    public static class User {
        public String s;
        public Integer i;

        public User(String s, Integer i) {
            this.s = s;
            this.i = i;
        }

        @Override
        public String toString() {
            return String.format("User(s='%s', i=%s)", s, i);
        }
    }

    public static class PojoCreatingFunction extends ScalarFunction {
        public User eval(String s, Integer i) {
            return new User(s, i);
        }
    }

    /** POJO for state. All fields nullable. */
    public static class Score {
        public String s;
        public Integer i;

        @Override
        public String toString() {
            return String.format("Score(s='%s', i=%s)", s, i);
        }
    }

    /** POJO for state. One field is not nullable and pre-initialized. */
    public static class ScoreWithDefaults {
        public String s;
        public int i = 99;

        @Override
        public String toString() {
            return String.format("ScoreWithDefaults(s='%s', i=%s)", s, i);
        }
    }

    /** POJO for state. */
    public static class VariantScore {
        public Variant v;

        @Override
        public String toString() {
            return String.format("VariantScore(v=%s)", v);
        }
    }

    private static final Map<String, String> MODE_SUMMARY =
            Map.ofEntries(
                    Map.entry("[INSERT, UPDATE_BEFORE, UPDATE_AFTER]", "retract-no-delete"),
                    Map.entry("[INSERT, UPDATE_AFTER]", "upsert-no-delete"),
                    Map.entry("[INSERT, UPDATE_BEFORE, UPDATE_AFTER, DELETE]", "retract"),
                    Map.entry("[INSERT, UPDATE_AFTER, DELETE]", "upsert-full-delete"),
                    Map.entry("[INSERT, UPDATE_AFTER, ~DELETE]", "upsert-partial-delete"));

    private static String toModeSummary(ChangelogMode mode) {
        return MODE_SUMMARY.get(mode.toString());
    }

    // --------------------------------------------------------------------------------------------
    // Broadcast state
    // --------------------------------------------------------------------------------------------

    /** Testing function. */
    public static class BroadcastStateFunction extends AppendProcessTableFunctionBase {
        public void eval(
                @StateHint ValueView<Integer> count,
                @StateHint(StateKind.BROADCAST) MapView<String, Integer> weights,
                @StateHint(StateKind.BROADCAST) ValueView<Integer> totalWeight,
                @StateHint(StateKind.BROADCAST) RuleStats stats,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row input,
                @ArgumentHint(BROADCAST_SEMANTIC_TABLE) Row rule)
                throws Exception {
            if (rule != null) {
                // Write access to broadcast state
                final String name = rule.getFieldAs("name");
                final int weight = rule.getFieldAs("weight");
                weights.put(name, weight);
                totalWeight.setValue(
                        Optional.ofNullable(totalWeight.getValue()).orElse(0) + weight);
                stats.rules++;
                stats.lastName = name;
                return;
            }
            if (input.<Integer>getFieldAs("score") < 0) {
                // Marker row that is independent of the broadcast table
                collectObjects(input);
                return;
            }
            // Read access to broadcast state, keyed state is accessible as usual
            final int c = Optional.ofNullable(count.getValue()).orElse(0) + 1;
            count.setValue(c);
            collectObjects(
                    input, c, weights.get(input.getFieldAs("name")), totalWeight.getValue(), stats);
        }
    }

    /**
     * Testing function that applies every broadcast rule exactly once to every set. Depending on
     * the order in which tables are processed, a rule is applied when a set is created or when an
     * existing set is notified. Timers act as synchronization barriers as they only fire after all
     * broadcast rows up to the timer's time have been processed.
     */
    public static class NotifyStatefulSetsRulesFunction extends AppendProcessTableFunctionBase {
        @SuppressWarnings("unused")
        public void eval(
                Context ctx,
                @StateHint ValueView<Integer> count,
                @StateHint MapView<String, Long> appliedRules,
                @StateHint(StateKind.BROADCAST) MapView<String, Long> allRules,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row input,
                @ArgumentHint({BROADCAST_SEMANTIC_TABLE, NOTIFY_STATEFUL_SETS}) Row rule)
                throws Exception {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);

            // Process row from table 't'
            if (input != null) {
                if (count.getValue() == null) {
                    // New set: catch up with all rules received so far
                    for (Map.Entry<String, Long> r : allRules.entries()) {
                        appliedRules.put(r.getKey(), r.getValue());
                    }
                    // Fires once all rules up to this time have been processed
                    // (in other words: when Eve triggers the release of Dave to all keys)
                    timeCtx.registerOnTime("middle", 3L);
                    // Exceeds all input timestamps, thus, only fires at the end of all tables
                    timeCtx.registerOnTime("end", 1000L);
                    count.setValue(1);
                } else {
                    count.setValue(count.getValue() + 1);
                }
                return;
            }

            final String ruleName = rule.getFieldAs("name");
            final long ruleTime = timeCtx.time();

            // Process row from table 'rules' - broadcast phase:
            // state scoped to a set is null, store the rule
            if (count == null) {
                allRules.put(ruleName, ruleTime);
                return;
            }

            // Process row from table 'rules' - notification phase:
            // state scoped to a set is present, apply the stored rule exactly once
            assertThat(allRules.get(ruleName)).isEqualTo(ruleTime);
            assertThat(appliedRules.contains(ruleName)).isFalse();
            assertThatThrownBy(() -> allRules.remove(ruleName))
                    .isInstanceOf(TableRuntimeException.class)
                    .hasMessageContaining("is read-only");
            appliedRules.put(ruleName, ruleTime);
        }

        public void onTimer(
                OnTimerContext ctx,
                ValueView<Integer> count,
                MapView<String, Long> appliedRules,
                MapView<String, Long> allRules)
                throws Exception {
            if (ctx.currentTimer().equals("end")) {
                // All rules have been applied to every set
                collectObjects(
                        count.getValue(), toSortedString(appliedRules), toSortedString(allRules));
                return;
            }
            // Only rules up to the timer's time are guaranteed to be applied
            final long time = ctx.timeContext(Long.class).time();
            final MapView<String, Long> passedRules = new MapView<>();
            for (Map.Entry<String, Long> r : appliedRules.entries()) {
                if (r.getValue() <= time) {
                    passedRules.put(r.getKey(), r.getValue());
                }
            }
            collectObjects(toSortedString(passedRules));
        }
    }

    /**
     * Testing function that notifies the set targeted by a rule. All output is independent of the
     * order in which main and broadcast tables are processed.
     */
    public static class NotifyRestoredSetFunction extends AppendProcessTableFunctionBase {
        @SuppressWarnings("unused")
        public void eval(
                @StateHint ValueView<String> setName,
                @StateHint(StateKind.BROADCAST) MapView<String, Integer> rules,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row input,
                @ArgumentHint({BROADCAST_SEMANTIC_TABLE, NOTIFY_STATEFUL_SETS}) Row rule)
                throws Exception {
            // Process row from table 't'
            if (input != null) {
                setName.setValue(input.getFieldAs("name"));
                collectObjects(input);
                return;
            }

            final String ruleName = rule.getFieldAs("name");

            // Process row from table 'rules' - broadcast phase:
            // state scoped to a set is null, store the rule
            if (setName == null) {
                rules.put(ruleName, rule.getFieldAs("weight"));
                return;
            }

            // Process row from table 'rules' - notification phase:
            // only the targeted set reacts, other sets might not exist yet
            if (ruleName.equals(setName.getValue())) {
                collectObjects(rule, toSortedString(rules));
            }
        }
    }

    /** POJO for broadcast state. */
    public static class RuleStats {
        public int rules;
        public String lastName;

        @Override
        public String toString() {
            return String.format("RuleStats(rules=%s, lastName=%s)", rules, lastName);
        }
    }

    /** Testing function that only performs lookups. Results are deterministic. */
    public static class BroadcastLookupFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @StateHint ValueView<Integer> count,
                @StateHint Score score,
                @StateHint(StateKind.BROADCAST) MapView<String, Integer> weights,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row input,
                @ArgumentHint(BROADCAST_SEMANTIC_TABLE) Row rules)
                throws Exception {
            if (rules != null) {
                // Keyed state has no key context
                assertThat(count).isNull();
                assertThat(score).isNull();
                // Clearing keyed state has no effect
                ctx.clearState("count");
                weights.put(rules.getFieldAs("name"), rules.getFieldAs("weight"));
                return;
            }
            final int c = Optional.ofNullable(count.getValue()).orElse(0) + 1;
            count.setValue(c);
            collectObjects(
                    input,
                    c,
                    // Always fruitless
                    weights.get(input.getFieldAs("name")),
                    weights.getClass().getSimpleName());
            // Fires once all tables (including broadcast tables) have been processed
            ctx.timeContext(Long.class).registerOnTime("end", Long.MAX_VALUE);
        }

        public void onTimer(
                ValueView<Integer> count, Score score, MapView<String, Integer> weights) {
            collectObjects(count.getValue(), toSortedString(weights));
        }
    }

    /** Testing function that filters by a broadcast block list. */
    public static class BroadcastFilterFunction extends ProcessTableFunction<String> {
        public void eval(
                @StateHint(StateKind.BROADCAST) MapView<String, Boolean> blocked,
                @ArgumentHint(ROW_SEMANTIC_TABLE) Row input,
                @ArgumentHint(BROADCAST_SEMANTIC_TABLE) Row rule)
                throws Exception {
            if (rule != null) {
                blocked.put(rule.getFieldAs("name"), true);
                return;
            }
            if (!blocked.contains(input.getFieldAs("name"))) {
                collect("not blocked");
            }
        }
    }

    /** Testing function with multiple partitioned and broadcast tables. */
    public static class MultiBroadcastFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @StateHint(StateKind.BROADCAST) MapView<String, Integer> weights,
                @StateHint(StateKind.BROADCAST) RuleStats stats,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in1,
                @ArgumentHint(BROADCAST_SEMANTIC_TABLE) Row rules1,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in2,
                @ArgumentHint(BROADCAST_SEMANTIC_TABLE) Row rules2)
                throws Exception {
            // The order in which tables are processed is not deterministic, thus, the content of
            // broadcast state is only verified via its invariants
            if (rules1 != null) {
                final String name = rules1.getFieldAs("name");
                final Integer weight = rules1.getFieldAs("weight");
                weights.put(name, weight);
                assertThat(weights.get(name)).isEqualTo(weight);
            } else if (rules2 != null) {
                stats.rules++;
                stats.lastName = rules2.getFieldAs("name");
            } else {
                final Row r = in1 != null ? in1 : in2;
                // Broadcast state is readable and consistent
                assertThat(stats.rules).isBetween(0, 2);
                assertThat(stats.lastName).isIn(null, "Dave", "Eve");
                assertThat(weights.get("Dave")).isIn(null, 3);
                assertThat(weights.get("Eve")).isIn(null, 4);
                collectObjects(in1, in2, weights.get(r.getFieldAs("name")));
                // Modifications of eager broadcast state are discarded for main tables
                stats.lastName = "discarded";
                // Fires once all tables (including broadcast tables) have been processed
                ctx.timeContext(Long.class).registerOnTime("end", Long.MAX_VALUE);
            }
        }

        public void onTimer(MapView<String, Integer> weights, RuleStats stats) {
            collectObjects(toSortedString(weights), stats);
        }
    }

    /**
     * Testing function with time next to a broadcast table with time attribute. The final timer
     * fires once all tables (including broadcast tables) have been processed.
     */
    public static class BroadcastTimersFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @StateHint(StateKind.BROADCAST) MapView<String, Long> ruleTimes,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row input,
                @ArgumentHint(BROADCAST_SEMANTIC_TABLE) Row rule)
                throws Exception {
            final TimeContext<Long> timeCtx = ctx.timeContext(Long.class);
            if (rule != null) {
                // Time is available for broadcast tables
                ruleTimes.put(rule.getFieldAs("name"), timeCtx.time());
                return;
            }
            collectObjects(
                    String.format("Processing input row %s at time %s", input, timeCtx.time()));
            // Exceeds all input timestamps, thus, only fires at the end of all tables
            timeCtx.registerOnTime("end", 1000L);
        }

        public void onTimer(MapView<String, Long> ruleTimes) throws Exception {
            collectObjects(toSortedString(ruleTimes));
        }
    }

    /** Testing function that clears broadcast state. */
    public static class BroadcastClearStateFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @StateHint ValueView<Integer> count,
                @StateHint(StateKind.BROADCAST) MapView<String, Integer> weights,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row input,
                @ArgumentHint(BROADCAST_SEMANTIC_TABLE) Row rule)
                throws Exception {
            if (rule != null) {
                weights.put(rule.getFieldAs("name"), rule.getFieldAs("weight"));
                // Only clears broadcast state, i.e. 'Dave' is removed but keyed state is not
                // affected
                if (rule.getFieldAs("name").equals("Dave")) {
                    ctx.clearAllState();
                }
                return;
            }
            count.setValue(Optional.ofNullable(count.getValue()).orElse(0) + 1);
            ctx.timeContext(Long.class).registerOnTime("end", Long.MAX_VALUE);
        }

        public void onTimer(ValueView<Integer> count, MapView<String, Integer> weights)
                throws Exception {
            collectObjects(count.getValue(), toSortedString(weights));
        }
    }

    private static String toSortedString(MapView<String, ?> map) {
        return map.getMap().entrySet().stream()
                .map(Objects::toString)
                .sorted()
                .collect(Collectors.joining(", ", "{", "}"));
    }

    /** Testing function. */
    public static class InvalidBroadcastCollectFunction extends AppendProcessTableFunctionBase {
        public void eval(
                @ArgumentHint(SET_SEMANTIC_TABLE) Row input,
                @ArgumentHint(BROADCAST_SEMANTIC_TABLE) Row rule) {
            collectObjects(input, rule);
        }
    }

    /** Testing function. */
    public static class InvalidBroadcastTimerFunction extends AppendProcessTableFunctionBase {
        public void eval(
                Context ctx,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row input,
                @ArgumentHint(BROADCAST_SEMANTIC_TABLE) Row rule) {
            if (rule != null) {
                ctx.timeContext(Long.class).registerOnTime(42L);
            }
        }
    }

    /** Testing function. */
    public static class InvalidBroadcastStateWriteFunction extends AppendProcessTableFunctionBase {
        public void eval(
                @StateHint(StateKind.BROADCAST) MapView<String, Integer> weights,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row input,
                @ArgumentHint(BROADCAST_SEMANTIC_TABLE) Row rule)
                throws Exception {
            if (input != null) {
                weights.put(input.getFieldAs("name"), 42);
            }
        }
    }

    /** POJO expecting BIGINT. */
    public static class CastingPojo {
        public String s;
        public long b;
        public @DataTypeHint("ROW<b BIGINT, t TIMESTAMP(6)>") Row r;

        public CastingPojo(String s, long b, Row r) {
            this.s = s;
            this.b = b;
            this.r = r;
        }

        @Override
        public String toString() {
            return String.format("CastingPojo(s='%s', b=%s, r=%s)", s, b, r);
        }
    }
}
