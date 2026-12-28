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

package org.apache.flink.table.planner.plan.stream.sql;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.graph.StreamGraphGenerator;
import org.apache.flink.streaming.api.lineage.LineageGraph;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;
import org.apache.flink.streaming.api.operators.async.AsyncWaitOperatorFactory;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.streaming.api.transformations.PartitionTransformation;
import org.apache.flink.streaming.runtime.partitioner.KeyGroupStreamPartitioner;
import org.apache.flink.table.api.PlanReference;
import org.apache.flink.table.api.StatementSet;
import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.api.config.OptimizerConfigOptions;
import org.apache.flink.table.api.internal.StatementSetImpl;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.planner.lineage.TableLineageDataset;
import org.apache.flink.table.planner.utils.TableTestBase;
import org.apache.flink.table.planner.utils.TableTestUtil;
import org.apache.flink.table.runtime.operators.TableKeyedAsyncWaitOperatorFactory;
import org.apache.flink.table.runtime.operators.join.lookup.KeyedLookupJoinWrapper;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests lookup metadata on real planner branches, without submitting jobs. */
class LookupJoinLineageGraphTest extends TableTestBase {
    static final String PREFIX = "default_catalog.default_database.";

    @Test
    void keyOrderedAsyncRetainsFactoryAndStateKeys() {
        TableTestUtil util = fixture(false, true);
        util.getTableEnv()
                .getConfig()
                .set(ExecutionConfigOptions.TABLE_EXEC_ASYNC_LOOKUP_KEY_ORDERED, true);
        createDimension(util, "Dim", true);
        List<Transformation<?>> roots =
                util.generateTransformations(
                        "INSERT INTO ResultTable SELECT /*+ LOOKUP('table'='d', 'async'='true', "
                                + "'output-mode'='allow_unordered') */ f.id, d.label FROM FactTable f "
                                + "LEFT JOIN Dim FOR SYSTEM_TIME AS OF f.pt d ON f.id=d.id");
        OneInputTransformation<?, ?> lookup = onlyLookup(roots);
        assertThat(lookup.getOperatorFactory())
                .isInstanceOf(TableKeyedAsyncWaitOperatorFactory.class);
        assertThat(lookup.getInputs().get(0)).isInstanceOf(PartitionTransformation.class);
        assertThat(((PartitionTransformation<?>) lookup.getInputs().get(0)).getPartitioner())
                .isInstanceOf(KeyGroupStreamPartitioner.class);
        assertThat(lookup.getStateKeySelector()).isNotNull();
        assertThat(lookup.getStateKeyType()).isNotNull();
        assertThat(lookup.getInputs()).hasSize(1);
        assertSingleLookupGraph(roots, "Dim");
    }

    @Test
    void upsertMaterializationRetainsKeyedOperatorAndState() {
        TableTestUtil util = fixture(false, true);
        util.getTableEnv()
                .getConfig()
                .set(
                        OptimizerConfigOptions.TABLE_OPTIMIZER_NONDETERMINISTIC_UPDATE_STRATEGY,
                        OptimizerConfigOptions.NonDeterministicUpdateStrategy.TRY_RESOLVE);
        createDimension(util, "Dim", false);
        List<Transformation<?>> roots = util.generateTransformations(insert("ResultTable", "Dim"));
        OneInputTransformation<?, ?> lookup = onlyLookup(roots);
        assertThat(lookup.getOperatorFactory()).isInstanceOf(SimpleOperatorFactory.class);
        assertThat(((SimpleOperatorFactory<?>) lookup.getOperatorFactory()).getOperator())
                .isInstanceOf(KeyedProcessOperator.class);
        KeyedProcessOperator<?, ?, ?> operator =
                (KeyedProcessOperator<?, ?, ?>)
                        ((SimpleOperatorFactory<?>) lookup.getOperatorFactory()).getOperator();
        assertThat(operator.getUserFunction()).isInstanceOf(KeyedLookupJoinWrapper.class);
        assertThat(lookup.getStateKeySelector()).isNotNull();
        assertThat(lookup.getStateKeyType()).isNotNull();
        assertThat(lookup.getInputs()).hasSize(1);
        assertSingleLookupGraph(roots, "Dim");
    }

    @Test
    void boundedBatchSupportsBothOrdinaryLookupBranches() {
        for (boolean async : new boolean[] {false, true}) {
            TableTestUtil util = fixture(true, false);
            createDimension(util, "Dim", async);
            List<Transformation<?>> roots =
                    util.generateTransformations(insert("ResultTable", "Dim"));
            assertThat(onlyLookup(roots).getOperatorFactory() instanceof AsyncWaitOperatorFactory)
                    .isEqualTo(async);
            assertSingleLookupGraph(roots, "Dim");
        }
    }

    @Test
    void statementSetKeepsLookupOffUnrelatedSink() {
        TableTestUtil util = fixture(false, false);
        createDimension(util, "Dim", false);
        createSink(util, "OtherSink", false);
        StatementSet statements = util.getTableEnv().createStatementSet();
        statements.addInsertSql(insert("ResultTable", "Dim"));
        statements.addInsertSql(
                "INSERT INTO OtherSink SELECT id, CAST(NULL AS STRING) FROM FactTable");
        List<Transformation<?>> roots =
                util.getPlanner().translate(((StatementSetImpl<?>) statements).getOperations());
        assertThat(edges(graph(roots)))
                .containsExactlyInAnyOrder(
                        edge("FactTable", "ResultTable"),
                        edge("Dim", "ResultTable"),
                        edge("FactTable", "OtherSink"));
    }

    @Test
    void identicalShortNamesInDifferentDatabasesStayIsolated() {
        TableTestUtil util = fixture(false, false);
        util.getTableEnv().executeSql("CREATE DATABASE first_db");
        util.getTableEnv().executeSql("CREATE DATABASE second_db");
        createDimension(util, "first_db.Dim", false);
        createDimension(util, "second_db.Dim", false);
        createSink(util, "OtherSink", false);
        StatementSet statements = util.getTableEnv().createStatementSet();
        statements.addInsertSql(insert("ResultTable", "first_db.Dim"));
        statements.addInsertSql(insert("OtherSink", "second_db.Dim"));
        List<Transformation<?>> roots =
                util.getPlanner().translate(((StatementSetImpl<?>) statements).getOperations());
        LineageGraph graph = graph(roots);
        assertThat(graph.sources()).hasSize(3);
        assertThat(graph.sinks()).hasSize(2);
        assertThat(edges(graph))
                .containsExactlyInAnyOrder(
                        edge("FactTable", "ResultTable"),
                        edge("FactTable", "OtherSink"),
                        "default_catalog.first_db.Dim -> " + PREFIX + "ResultTable",
                        "default_catalog.second_db.Dim -> " + PREFIX + "OtherSink");
    }

    @Test
    void twoLookupsKeepBothDimensionInputs() {
        TableTestUtil util = fixture(false, false);
        createDimension(util, "Dim", false);
        createDimension(util, "SecondDim", true);
        List<Transformation<?>> roots =
                util.generateTransformations(
                        "INSERT INTO ResultTable SELECT f.id, CONCAT(d.label, e.label) "
                                + "FROM FactTable f LEFT JOIN Dim FOR SYSTEM_TIME AS OF f.pt d ON f.id=d.id "
                                + "LEFT JOIN SecondDim FOR SYSTEM_TIME AS OF f.pt e ON f.id=e.id");
        assertThat(lookups(roots)).hasSize(2);
        assertThat(
                        lookups(roots).stream()
                                .filter(
                                        t ->
                                                t.getOperatorFactory()
                                                        instanceof AsyncWaitOperatorFactory)
                                .count())
                .isEqualTo(1);
        assertThat(edges(graph(roots)))
                .containsExactlyInAnyOrder(
                        edge("FactTable", "ResultTable"),
                        edge("Dim", "ResultTable"),
                        edge("SecondDim", "ResultTable"));
    }

    @Test
    void compiledPlanRoundTripRebuildsLookupMetadata() {
        TableTestUtil util = fixture(false, false);
        createDimension(util, "Dim", false);
        String json =
                util.getTableEnv().compilePlanSql(insert("ResultTable", "Dim")).asJsonString();
        // Load through the planner API so translation can be inspected without execute().
        List<Transformation<?>> restored =
                util.getPlanner()
                        .translatePlan(
                                util.getPlanner().loadPlan(PlanReference.fromJsonString(json)));
        assertSingleLookupGraph(restored, "Dim");
        assertThat(onlyLookup(restored).getInputs()).hasSize(1);
    }

    @Test
    void originalMasterCompiledPlanRebuildsLookupMetadata() {
        TableTestUtil util = fixture(false, false);
        createDimension(util, "LookupDimension", false);
        // Exported using unmodified master 75a3d070198c before the lineage patch.
        // The original planner/runtime class origins and JSON digest are recorded locally.
        String originalPlan =
                "{"
                        + "\n"
                        + "  \"flinkVersion\" : \"2.5\","
                        + "\n"
                        + "  \"nodes\" : [ {"
                        + "\n"
                        + "    \"id\" : 1,"
                        + "\n"
                        + "    \"type\" : \"stream-exec-table-source-scan_2\","
                        + "\n"
                        + "    \"scanTableSource\" : {"
                        + "\n"
                        + "      \"table\" : {"
                        + "\n"
                        + "        \"identifier\" : \"`default_catalog`.`default_database`.`FactTable`\","
                        + "\n"
                        + "        \"resolvedTable\" : {"
                        + "\n"
                        + "          \"schema\" : {"
                        + "\n"
                        + "            \"columns\" : [ {"
                        + "\n"
                        + "              \"name\" : \"id\","
                        + "\n"
                        + "              \"dataType\" : \"INT\""
                        + "\n"
                        + "            }, {"
                        + "\n"
                        + "              \"name\" : \"pt\","
                        + "\n"
                        + "              \"kind\" : \"COMPUTED\","
                        + "\n"
                        + "              \"expression\" : {"
                        + "\n"
                        + "                \"rexNode\" : {"
                        + "\n"
                        + "                  \"kind\" : \"CALL\","
                        + "\n"
                        + "                  \"internalName\" : \"$PROCTIME$1\","
                        + "\n"
                        + "                  \"type\" : {"
                        + "\n"
                        + "                    \"type\" : \"TIMESTAMP_WITH_LOCAL_TIME_ZONE\","
                        + "\n"
                        + "                    \"nullable\" : false,"
                        + "\n"
                        + "                    \"precision\" : 3,"
                        + "\n"
                        + "                    \"kind\" : \"PROCTIME\""
                        + "\n"
                        + "                  }"
                        + "\n"
                        + "                },"
                        + "\n"
                        + "                \"serializableString\" : \"PROCTIME()\""
                        + "\n"
                        + "              }"
                        + "\n"
                        + "            } ]"
                        + "\n"
                        + "          },"
                        + "\n"
                        + "          \"options\" : {"
                        + "\n"
                        + "            \"bounded\" : \"false\","
                        + "\n"
                        + "            \"connector\" : \"values\""
                        + "\n"
                        + "          }"
                        + "\n"
                        + "        }"
                        + "\n"
                        + "      }"
                        + "\n"
                        + "    },"
                        + "\n"
                        + "    \"outputType\" : \"ROW<`id` INT>\","
                        + "\n"
                        + "    \"description\" : \"TableSourceScan(table=[[default_catalog, default_database, FactTable]], fields=[id])\""
                        + "\n"
                        + "  }, {"
                        + "\n"
                        + "    \"id\" : 2,"
                        + "\n"
                        + "    \"type\" : \"stream-exec-lookup-join_1\","
                        + "\n"
                        + "    \"joinType\" : \"LEFT\","
                        + "\n"
                        + "    \"joinCondition\" : null,"
                        + "\n"
                        + "    \"temporalTable\" : {"
                        + "\n"
                        + "      \"lookupTableSource\" : {"
                        + "\n"
                        + "        \"table\" : {"
                        + "\n"
                        + "          \"identifier\" : \"`default_catalog`.`default_database`.`LookupDimension`\","
                        + "\n"
                        + "          \"resolvedTable\" : {"
                        + "\n"
                        + "            \"schema\" : {"
                        + "\n"
                        + "              \"columns\" : [ {"
                        + "\n"
                        + "                \"name\" : \"id\","
                        + "\n"
                        + "                \"dataType\" : \"INT\""
                        + "\n"
                        + "              }, {"
                        + "\n"
                        + "                \"name\" : \"label\","
                        + "\n"
                        + "                \"dataType\" : \"VARCHAR(2147483647)\""
                        + "\n"
                        + "              } ]"
                        + "\n"
                        + "            },"
                        + "\n"
                        + "            \"options\" : {"
                        + "\n"
                        + "              \"async\" : \"false\","
                        + "\n"
                        + "              \"bounded\" : \"true\","
                        + "\n"
                        + "              \"connector\" : \"values\","
                        + "\n"
                        + "              \"disable-lookup\" : \"false\""
                        + "\n"
                        + "            }"
                        + "\n"
                        + "          }"
                        + "\n"
                        + "        }"
                        + "\n"
                        + "      },"
                        + "\n"
                        + "      \"outputType\" : \"ROW<`id` INT, `label` VARCHAR(2147483647)> NOT NULL\""
                        + "\n"
                        + "    },"
                        + "\n"
                        + "    \"lookupKeys\" : {"
                        + "\n"
                        + "      \"0\" : {"
                        + "\n"
                        + "        \"type\" : \"FieldRef\","
                        + "\n"
                        + "        \"index\" : 0"
                        + "\n"
                        + "      }"
                        + "\n"
                        + "    },"
                        + "\n"
                        + "    \"projectionOnTemporalTable\" : null,"
                        + "\n"
                        + "    \"filterOnTemporalTable\" : null,"
                        + "\n"
                        + "    \"lookupKeyContainsPrimaryKey\" : false,"
                        + "\n"
                        + "    \"inputChangelogMode\" : [ \"INSERT\" ],"
                        + "\n"
                        + "    \"inputProperties\" : [ {"
                        + "\n"
                        + "      \"requiredDistribution\" : {"
                        + "\n"
                        + "        \"type\" : \"UNKNOWN\""
                        + "\n"
                        + "      },"
                        + "\n"
                        + "      \"damBehavior\" : \"PIPELINED\","
                        + "\n"
                        + "      \"priority\" : 0"
                        + "\n"
                        + "    } ],"
                        + "\n"
                        + "    \"outputType\" : \"ROW<`id` INT, `id0` INT, `label` VARCHAR(2147483647)>\","
                        + "\n"
                        + "    \"description\" : \"LookupJoin(table=[default_catalog.default_database.LookupDimension], joinType=[LeftOuterJoin], lookup=[id=id], select=[id, id0, label])\","
                        + "\n"
                        + "    \"preferCustomShuffle\" : false"
                        + "\n"
                        + "  }, {"
                        + "\n"
                        + "    \"id\" : 3,"
                        + "\n"
                        + "    \"type\" : \"stream-exec-calc_1\","
                        + "\n"
                        + "    \"projection\" : [ {"
                        + "\n"
                        + "      \"kind\" : \"INPUT_REF\","
                        + "\n"
                        + "      \"inputIndex\" : 0,"
                        + "\n"
                        + "      \"type\" : \"INT\""
                        + "\n"
                        + "    }, {"
                        + "\n"
                        + "      \"kind\" : \"INPUT_REF\","
                        + "\n"
                        + "      \"inputIndex\" : 2,"
                        + "\n"
                        + "      \"type\" : \"VARCHAR(2147483647)\""
                        + "\n"
                        + "    } ],"
                        + "\n"
                        + "    \"condition\" : null,"
                        + "\n"
                        + "    \"inputProperties\" : [ {"
                        + "\n"
                        + "      \"requiredDistribution\" : {"
                        + "\n"
                        + "        \"type\" : \"UNKNOWN\""
                        + "\n"
                        + "      },"
                        + "\n"
                        + "      \"damBehavior\" : \"PIPELINED\","
                        + "\n"
                        + "      \"priority\" : 0"
                        + "\n"
                        + "    } ],"
                        + "\n"
                        + "    \"outputType\" : \"ROW<`id` INT, `label` VARCHAR(2147483647)>\","
                        + "\n"
                        + "    \"description\" : \"Calc(select=[id, label])\""
                        + "\n"
                        + "  }, {"
                        + "\n"
                        + "    \"id\" : 4,"
                        + "\n"
                        + "    \"type\" : \"stream-exec-sink_2\","
                        + "\n"
                        + "    \"configuration\" : {"
                        + "\n"
                        + "      \"table.exec.sink.keyed-shuffle\" : \"AUTO\","
                        + "\n"
                        + "      \"table.exec.sink.not-null-enforcer\" : \"ERROR\","
                        + "\n"
                        + "      \"table.exec.sink.rowtime-inserter\" : \"ENABLED\","
                        + "\n"
                        + "      \"table.exec.sink.type-length-enforcer\" : \"IGNORE\","
                        + "\n"
                        + "      \"table.exec.sink.upsert-materialize\" : \"AUTO\""
                        + "\n"
                        + "    },"
                        + "\n"
                        + "    \"dynamicTableSink\" : {"
                        + "\n"
                        + "      \"table\" : {"
                        + "\n"
                        + "        \"identifier\" : \"`default_catalog`.`default_database`.`ResultTable`\","
                        + "\n"
                        + "        \"resolvedTable\" : {"
                        + "\n"
                        + "          \"schema\" : {"
                        + "\n"
                        + "            \"columns\" : [ {"
                        + "\n"
                        + "              \"name\" : \"id\","
                        + "\n"
                        + "              \"dataType\" : \"INT\""
                        + "\n"
                        + "            }, {"
                        + "\n"
                        + "              \"name\" : \"label\","
                        + "\n"
                        + "              \"dataType\" : \"VARCHAR(2147483647)\""
                        + "\n"
                        + "            } ]"
                        + "\n"
                        + "          },"
                        + "\n"
                        + "          \"options\" : {"
                        + "\n"
                        + "            \"connector\" : \"values\","
                        + "\n"
                        + "            \"sink-insert-only\" : \"true\""
                        + "\n"
                        + "          }"
                        + "\n"
                        + "        }"
                        + "\n"
                        + "      }"
                        + "\n"
                        + "    },"
                        + "\n"
                        + "    \"inputChangelogMode\" : [ \"INSERT\" ],"
                        + "\n"
                        + "    \"inputProperties\" : [ {"
                        + "\n"
                        + "      \"requiredDistribution\" : {"
                        + "\n"
                        + "        \"type\" : \"UNKNOWN\""
                        + "\n"
                        + "      },"
                        + "\n"
                        + "      \"damBehavior\" : \"PIPELINED\","
                        + "\n"
                        + "      \"priority\" : 0"
                        + "\n"
                        + "    } ],"
                        + "\n"
                        + "    \"outputType\" : \"ROW<`id` INT, `label` VARCHAR(2147483647)>\","
                        + "\n"
                        + "    \"description\" : \"Sink(table=[default_catalog.default_database.ResultTable], fields=[id, label])\""
                        + "\n"
                        + "  } ],"
                        + "\n"
                        + "  \"edges\" : [ {"
                        + "\n"
                        + "    \"source\" : 1,"
                        + "\n"
                        + "    \"target\" : 2,"
                        + "\n"
                        + "    \"shuffle\" : {"
                        + "\n"
                        + "      \"type\" : \"FORWARD\""
                        + "\n"
                        + "    },"
                        + "\n"
                        + "    \"shuffleMode\" : \"PIPELINED\""
                        + "\n"
                        + "  }, {"
                        + "\n"
                        + "    \"source\" : 2,"
                        + "\n"
                        + "    \"target\" : 3,"
                        + "\n"
                        + "    \"shuffle\" : {"
                        + "\n"
                        + "      \"type\" : \"FORWARD\""
                        + "\n"
                        + "    },"
                        + "\n"
                        + "    \"shuffleMode\" : \"PIPELINED\""
                        + "\n"
                        + "  }, {"
                        + "\n"
                        + "    \"source\" : 3,"
                        + "\n"
                        + "    \"target\" : 4,"
                        + "\n"
                        + "    \"shuffle\" : {"
                        + "\n"
                        + "      \"type\" : \"FORWARD\""
                        + "\n"
                        + "    },"
                        + "\n"
                        + "    \"shuffleMode\" : \"PIPELINED\""
                        + "\n"
                        + "  } ]"
                        + "\n"
                        + "}";
        assertThat(originalPlan).doesNotContain("additionalLineageSources");
        List<Transformation<?>> restored =
                util.getPlanner()
                        .translatePlan(
                                util.getPlanner()
                                        .loadPlan(PlanReference.fromJsonString(originalPlan)));
        assertSingleLookupGraph(restored, "LookupDimension");
        assertThat(onlyLookup(restored).getInputs()).hasSize(1);
    }

    @Test
    void logicalDatasetRetainsCatalogSchemaAndObjectPath() {
        TableTestUtil util = fixture(false, false);
        createDimension(util, "Dim", false);
        List<Transformation<?>> roots = util.generateTransformations(insert("ResultTable", "Dim"));
        TableLineageDataset dataset =
                (TableLineageDataset)
                        onlyLookup(roots).getAdditionalLineageSources().get(0).datasets().get(0);
        assertThat(dataset.name()).isEqualTo(PREFIX + "Dim");
        assertThat(dataset.namespace()).isEqualTo("values://TestValuesLookupFunction");
        assertThat(dataset.facets()).isEmpty();
        assertThat(dataset.objectPath()).isEqualTo(new ObjectPath("default_database", "Dim"));
        assertThat(dataset.catalogContext().getCatalogName()).isEqualTo("default_catalog");
        assertThat(dataset.catalogContext().getClazz())
                .isEqualTo(util.getTableEnv().getCatalog("default_catalog").get().getClass());
        CatalogTable expected =
                ((TableEnvironmentImpl) util.getTableEnv())
                        .getCatalogManager()
                        .getTable(ObjectIdentifier.of("default_catalog", "default_database", "Dim"))
                        .get()
                        .getTable();
        assertThat(dataset.table()).isInstanceOf(CatalogTable.class);
        CatalogTable actual = (CatalogTable) dataset.table();
        assertThat(actual.getTableKind()).isEqualTo(expected.getTableKind());
        assertThat(actual.getUnresolvedSchema().toString())
                .isEqualTo(expected.getUnresolvedSchema().toString());
        assertThat(actual.getOptions()).isEqualTo(expected.getOptions());
        assertThat(actual.getPartitionKeys())
                .containsExactlyElementsOf(expected.getPartitionKeys());
        assertThat(actual.getComment()).isEqualTo(expected.getComment());
        assertThat(actual.getUnresolvedSchema().getColumns())
                .extracting(column -> column.getName())
                .containsExactly("id", "label");
        assertSingleLookupGraph(roots, "Dim");
    }

    TableTestUtil fixture(boolean batch, boolean updating) {
        TableTestUtil util =
                batch
                        ? batchTestUtil(TableConfig.getDefault())
                        : streamTestUtil(TableConfig.getDefault());
        util.getTableEnv()
                .executeSql(
                        "CREATE TABLE FactTable (id INT, pt AS PROCTIME()"
                                + (updating ? ", PRIMARY KEY (id) NOT ENFORCED" : "")
                                + ") WITH ('connector'='values', "
                                + "'bounded'='"
                                + batch
                                + "', 'changelog-mode'='"
                                + (updating ? "I,UA,UB,D" : "I")
                                + "')");
        createSink(util, "ResultTable", updating);
        return util;
    }

    static void createSink(TableTestUtil util, String name, boolean updating) {
        util.getTableEnv()
                .executeSql(
                        "CREATE TABLE "
                                + name
                                + " (id INT, label STRING) WITH ('connector'='values', 'sink-insert-only'='"
                                + !updating
                                + "')");
    }

    static void createDimension(TableTestUtil util, String name, boolean async) {
        util.getTableEnv()
                .executeSql(
                        "CREATE TABLE "
                                + name
                                + " (id INT, label STRING) WITH ('connector'='values', 'bounded'='true', "
                                + "'disable-lookup'='false', 'async'='"
                                + async
                                + "')");
    }

    static String insert(String sink, String dimension) {
        return "INSERT INTO "
                + sink
                + " SELECT f.id, d.label FROM FactTable f LEFT JOIN "
                + dimension
                + " FOR SYSTEM_TIME AS OF f.pt d ON f.id=d.id";
    }

    static List<OneInputTransformation<?, ?>> lookups(List<Transformation<?>> roots) {
        return roots.stream()
                .flatMap(t -> t.getTransitivePredecessors().stream())
                .distinct()
                .filter(OneInputTransformation.class::isInstance)
                .map(t -> (OneInputTransformation<?, ?>) t)
                .filter(t -> t.getName().contains("LookupJoin"))
                .collect(Collectors.toList());
    }

    static OneInputTransformation<?, ?> onlyLookup(List<Transformation<?>> roots) {
        List<OneInputTransformation<?, ?>> lookups = lookups(roots);
        assertThat(lookups).hasSize(1);
        assertThat(lookups.get(0).getAdditionalLineageSources()).hasSize(1);
        return lookups.get(0);
    }

    static LineageGraph graph(List<Transformation<?>> roots) {
        return new StreamGraphGenerator(roots, new ExecutionConfig(), new CheckpointConfig())
                .generate()
                .getLineageGraph();
    }

    static void assertSingleLookupGraph(List<Transformation<?>> roots, String dimension) {
        LineageGraph graph = graph(roots);
        assertThat(graph.sources()).hasSize(2);
        assertThat(graph.sinks()).hasSize(1);
        assertThat(edges(graph))
                .containsExactlyInAnyOrder(
                        edge("FactTable", "ResultTable"), edge(dimension, "ResultTable"));
        graph.relations()
                .forEach(
                        e -> {
                            assertThat(e.sink()).isSameAs(graph.sinks().get(0));
                            assertThat(graph.sources())
                                    .anySatisfy(s -> assertThat(s).isSameAs(e.source()));
                        });
    }

    static List<String> edges(LineageGraph graph) {
        return graph.relations().stream()
                .map(
                        e ->
                                e.source().datasets().get(0).name()
                                        + " -> "
                                        + e.sink().datasets().get(0).name())
                .collect(Collectors.toList());
    }

    static String edge(String source, String sink) {
        return PREFIX + source + " -> " + PREFIX + sink;
    }
}
