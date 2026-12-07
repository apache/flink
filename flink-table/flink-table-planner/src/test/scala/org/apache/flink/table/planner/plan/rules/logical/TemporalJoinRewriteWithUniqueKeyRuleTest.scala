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
package org.apache.flink.table.planner.plan.rules.logical

import org.apache.flink.table.api.ValidationException
import org.apache.flink.table.planner.plan.optimize.program._
import org.apache.flink.table.planner.plan.optimize.program.FlinkStreamProgram.PHYSICAL
import org.apache.flink.table.planner.utils.{StreamTableTestUtil, TableTestBase}

import org.apache.calcite.plan.hep.HepMatchOrder
import org.apache.calcite.tools.RuleSets
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.{BeforeEach, Test}

/** Test for [[TemporalJoinRewriteWithUniqueKeyRule]]. */
class TemporalJoinRewriteWithUniqueKeyRuleTest extends TableTestBase {
  protected val util: StreamTableTestUtil = streamTestUtil()

  @BeforeEach
  def setup(): Unit = {
    util.buildStreamProgram(PHYSICAL)
    val chainedProgram = util.getStreamProgram()
    // add test rule
    chainedProgram.addLast(
      "test_rules",
      FlinkHepRuleSetProgramBuilder.newBuilder
        .setHepRulesExecutionType(HEP_RULES_EXECUTION_TYPE.RULE_SEQUENCE)
        .setHepMatchOrder(HepMatchOrder.BOTTOM_UP)
        .add(RuleSets.ofList(
          FlinkLogicalRankRule.INSTANCE,
          CalcRankTransposeRule.INSTANCE,
          ConstantRankNumberColumnRemoveRule.INSTANCE,
          CalcSnapshotTransposeRule.INSTANCE,
          TemporalJoinRewriteWithUniqueKeyRule.INSTANCE
        ))
        .build()
    )

    util.replaceStreamProgram(chainedProgram)

    util.addTable("""
                    |CREATE TABLE T1 (
                    | id STRING,
                    | mount INT,
                    | proctime as PROCTIME(),
                    | rowtime TIMESTAMP(3),
                    | WATERMARK FOR rowtime AS rowtime
                    |) WITH (
                    | 'connector' = 'COLLECTION',
                    | 'is-bounded' = 'false'
                    |)
      """.stripMargin)

    // lookup table, CollectionTableSource implements LookupableTableSource interface
    util.addTable("""
                    |CREATE TABLE T2 (
                    | id STRING,
                    | rate INT,
                    | rowtime TIMESTAMP(3),
                    | WATERMARK FOR rowtime AS rowtime,
                    | PRIMARY KEY(id) NOT ENFORCED
                    |) WITH (
                    | 'connector' = 'COLLECTION',
                    | 'is-bounded' = 'false'
                    |)
      """.stripMargin)

    util.addTable("""
                    |CREATE TABLE T3 (
                    | id STRING,
                    | rate INT,
                    | rowtime TIMESTAMP(3),
                    | WATERMARK FOR rowtime AS rowtime
                    |) WITH (
                    | 'connector' = 'COLLECTION',
                    | 'is-bounded' = 'false'
                    |)
      """.stripMargin)

    util.addTable(
      " CREATE VIEW DeduplicatedView as SELECT id, rate, rowtime FROM " +
        "  (SELECT *, " +
        "          ROW_NUMBER() OVER (PARTITION BY id ORDER BY rowtime DESC) AS rowNum " +
        "   FROM T3 " +
        "  ) T " +
        "  WHERE rowNum = 1")
  }

  @Test
  def testPrimaryKeyInTemporalJoin(): Unit = {
    util.verifyRelPlan(
      "SELECT * FROM T1 JOIN T2 FOR SYSTEM_TIME AS OF T1.rowtime AS T " +
        "ON T1.id = T.id")
  }

  @Test
  def testInferredPrimaryKeyInTemporalJoin(): Unit = {
    util.verifyRelPlan(
      "SELECT * FROM T1 JOIN DeduplicatedView FOR SYSTEM_TIME AS OF " +
        "T1.rowtime AS T ON T1.id = T.id")
  }

  @Test
  def testPrimaryKeyInTemporalJoinOnTrue(): Unit = {
    assertThatThrownBy(
      () =>
        util.verifyRelPlan(
          "SELECT * FROM T1 JOIN T2 FOR SYSTEM_TIME AS OF T1.rowtime AS T " +
            "ON TRUE"))
      .hasMessageContaining(
        "A temporal join requires an equality condition between a column of the left side and " +
          "a column of the right side in its ON clause")
      .isInstanceOf[ValidationException]
  }

  @Test
  def testInvalidPrimaryKeyInTemporalJoin(): Unit = {
    util.addTable("""
                    |CREATE TABLE noPkTable (
                    | id STRING,
                    | rate INT,
                    | rowtime TIMESTAMP(3),
                    | WATERMARK FOR rowtime AS rowtime
                    |) WITH (
                    | 'connector' = 'COLLECTION',
                    | 'is-bounded' = 'false'
                    |)
      """.stripMargin)

    assertThatThrownBy(
      () =>
        util.verifyRelPlan(
          "SELECT * FROM T1 LEFT JOIN noPkTable FOR SYSTEM_TIME AS OF " +
            "T1.rowtime AS T ON T1.id = T.id"))
      .hasMessageContaining(
        "The right side of an event-time temporal join must have a primary key or unique key " +
          "on (a subset of) the join columns, but none can be derived. Declare a PRIMARY KEY " +
          "NOT ENFORCED on the right table, or deduplicate it to the last row per key with " +
          "ROW_NUMBER() OVER (PARTITION BY <key> ORDER BY rowtime DESC) = 1.")
      .isInstanceOf[ValidationException]
  }

  @Test
  def testInvalidInferredPrimaryKeyInTemporalJoin(): Unit = {
    util.addTable(
      " CREATE VIEW noPkView as SELECT id, rate, rowtime FROM " +
        "  (SELECT *, " +
        "          ROW_NUMBER() OVER (PARTITION BY id ORDER BY rowtime DESC) AS rowNum " +
        "   FROM T3 " +
        "  ) T " +
        "  WHERE rowNum = 2")

    assertThatThrownBy(
      () =>
        util.verifyRelPlan(
          "SELECT * FROM T1 JOIN noPkView FOR SYSTEM_TIME AS OF " +
            "T1.rowtime AS T ON T1.id = T.id"))
      .hasMessageContaining(
        "The right side of an event-time temporal join must have a primary key or unique key " +
          "on (a subset of) the join columns, but none can be derived. Declare a PRIMARY KEY " +
          "NOT ENFORCED on the right table, or deduplicate it to the last row per key with " +
          "ROW_NUMBER() OVER (PARTITION BY <key> ORDER BY rowtime DESC) = 1.")
      .isInstanceOf[ValidationException]
  }

  @Test
  def testInferredPrimaryKeyInTemporalJoinOnTrue(): Unit = {
    assertThatThrownBy(
      () =>
        util.verifyRelPlan(
          "SELECT * FROM T1 JOIN DeduplicatedView FOR SYSTEM_TIME AS OF " +
            "T1.rowtime AS T ON TRUE"))
      .hasMessageContaining(
        "A temporal join requires an equality condition between a column of the left side and " +
          "a column of the right side in its ON clause")
      .isInstanceOf[ValidationException]
  }
}
