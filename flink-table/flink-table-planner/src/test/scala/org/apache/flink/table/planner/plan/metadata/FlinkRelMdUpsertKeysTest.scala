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
package org.apache.flink.table.planner.plan.metadata

import org.apache.flink.table.api.config.ExecutionConfigOptions
import org.apache.flink.table.planner.plan.`trait`.FlinkRelDistribution
import org.apache.flink.table.planner.plan.logical.WindowAttachedWindowingStrategy
import org.apache.flink.table.planner.plan.nodes.calcite.LogicalExpand
import org.apache.flink.table.planner.plan.nodes.logical.FlinkLogicalOverAggregate
import org.apache.flink.table.planner.plan.nodes.physical.stream.{StreamPhysicalExchange, StreamPhysicalOverAggregate, StreamPhysicalRank, StreamPhysicalTableSourceScan, StreamPhysicalWindowRank}
import org.apache.flink.table.planner.plan.schema.TableSourceTable
import org.apache.flink.table.planner.plan.utils.{ExpandUtil, RankProcessStrategy}
import org.apache.flink.table.runtime.operators.rank.{ConstantRankRange, RankType}

import com.google.common.collect.{ImmutableList, ImmutableSet}
import org.apache.calcite.prepare.CalciteCatalogReader
import org.apache.calcite.rel.`type`.{RelDataType, RelDataTypeFieldImpl}
import org.apache.calcite.rel.{RelCollations, RelFieldCollation, RelNode}
import org.apache.calcite.rel.core.{JoinRelType, Window}
import org.apache.calcite.rel.hint.RelHint
import org.apache.calcite.rel.logical.LogicalProject
import org.apache.calcite.rex.{RexInputRef, RexNode, RexWindowBounds}
import org.apache.calcite.sql.`type`.SqlTypeName.{VARBINARY, VARCHAR}
import org.apache.calcite.sql.SqlWindow
import org.apache.calcite.sql.fun.SqlStdOperatorTable.{EQUALS, LESS_THAN, MAX}
import org.apache.calcite.sql.parser.SqlParserPos
import org.apache.calcite.util.ImmutableBitSet
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.Test

import java.util.Collections

import scala.collection.JavaConverters.{seqAsJavaListConverter, setAsJavaSetConverter}

class FlinkRelMdUpsertKeysTest extends FlinkRelMdHandlerTestBase {

  @Test
  def testGetUpsertKeysOnTableScan(): Unit = {
    Array(studentLogicalScan, studentBatchScan, studentStreamScan).foreach {
      scan => assertEquals(toBitSet(Array(0)), mq.getUpsertKeys(scan))
    }

    Array(empLogicalScan, empBatchScan, empStreamScan).foreach {
      scan => assertNull(mq.getUpsertKeys(scan))
    }

    val table = relBuilder.getRelOptSchema
      .asInstanceOf[CalciteCatalogReader]
      .getTable(java.util.List.of[String]("projected_table_source_table"))
      .asInstanceOf[TableSourceTable]
    val tableSourceScan = new StreamPhysicalTableSourceScan(
      cluster,
      streamPhysicalTraits,
      Collections.emptyList[RelHint](),
      table)
    assertEquals(toBitSet(Array(0, 2)), mq.getUpsertKeys(tableSourceScan))
  }

  @Test
  def testGetUpsertKeysOnProjectedTableScanWithPartialCompositePrimaryKey(): Unit = {
    val table = relBuilder.getRelOptSchema
      .asInstanceOf[CalciteCatalogReader]
      .getTable(java.util.List.of[String]("projected_table_source_table_with_partial_pk"))
      .asInstanceOf[TableSourceTable]
    val tableSourceScan = new StreamPhysicalTableSourceScan(
      cluster,
      streamPhysicalTraits,
      Collections.emptyList[RelHint](),
      table)
    assertNull(mq.getUpsertKeys(tableSourceScan))
  }

  @Test
  def testGetUpsertKeysOnValues(): Unit = {
    assertNull(mq.getUpsertKeys(logicalValues))
    assertNull(mq.getUpsertKeys(emptyValues))
  }

  @Test
  def testGetUpsertKeysOnProject(): Unit = {
    assertEquals(toBitSet(Array(0)), mq.getUpsertKeys(logicalProject))

    relBuilder.push(studentLogicalScan)
    // id=1, id, cast(id AS bigint not null), cast(id AS int), $1
    val exprs = java.util.List.of(
      relBuilder.call(EQUALS, relBuilder.field(0), relBuilder.literal(1)),
      relBuilder.field(0),
      // INT -> BIGINT is an injective cast, so position 2 is now also an upsert key
      rexBuilder.makeCast(longType, relBuilder.field(0)),
      rexBuilder.makeCast(intType, relBuilder.field(0)),
      relBuilder.field(1)
    )
    val project1 = relBuilder.project(exprs).build()

    assertEquals(toBitSet(Array(1), Array(2)), mq.getUpsertKeys(project1))
  }

  @Test
  def testGetUpsertKeysOnProjectWithInjectiveCastToString(): Unit = {
    // INT -> STRING is an injective cast (each distinct int maps to a distinct string).
    // When an upsert key column is cast this way, the key property is preserved.
    relBuilder.push(studentLogicalScan)

    val stringType = typeFactory.createSqlType(VARCHAR, 100)

    // Project: CAST(id AS STRING), name
    val exprs = java.util.List.of(
      rexBuilder.makeCast(stringType, relBuilder.field(0)), // CAST(id AS STRING)
      relBuilder.field(1) // name
    )
    val project = relBuilder.project(exprs).build()

    // The casted id at position 0 should still be recognized as upsert key
    assertEquals(toBitSet(Array(0)), mq.getUpsertKeys(project))
  }

  @Test
  def testGetUpsertKeysOnProjectWithMultipleKeyReferences(): Unit = {
    // When the same upsert key column appears multiple times in a projection
    // (either raw or via injective cast), all references are recognized as keys.
    relBuilder.push(studentLogicalScan)

    val stringType = typeFactory.createSqlType(VARCHAR, 100)

    // Project: CAST(id AS STRING), id, name
    val exprs = java.util.List.of(
      rexBuilder.makeCast(stringType, relBuilder.field(0)), // CAST(id AS STRING) - injective
      relBuilder.field(0), // id (raw reference)
      relBuilder.field(1) // name
    )
    val project = relBuilder.project(exprs).build()

    // Both position 0 (STRING cast of id) and position 1 (raw id) are upsert keys
    assertEquals(toBitSet(Array(0), Array(1)), mq.getUpsertKeys(project))
  }

  @Test
  def testGetUpsertKeysOnProjectNonInjectiveCastLosesKey(): Unit = {
    // STRING -> INT is NOT an injective cast (e.g., "1" and "01" both become 1).
    // When an upsert key is cast this way, the key property is lost.
    relBuilder.push(studentLogicalScan)

    val stringType = typeFactory.createSqlType(VARCHAR, 100)

    // First, project id as STRING to simulate a STRING key column
    val stringKeyExprs = java.util.List.of(
      rexBuilder.makeCast(stringType, relBuilder.field(0)), // CAST(id AS STRING)
      relBuilder.field(1) // name
    )
    val stringKeyProject = relBuilder.project(stringKeyExprs).build()
    assertEquals(toBitSet(Array(0)), mq.getUpsertKeys(stringKeyProject))

    // Now cast the STRING back to INT - this is a non-injective cast
    relBuilder.push(stringKeyProject)
    val narrowedExprs = java.util.List.of(
      rexBuilder.makeCast(intType, relBuilder.field(0)), // CAST(string_id AS INT) - NOT injective
      relBuilder.field(1) // name
    )
    val narrowedProject = relBuilder.project(narrowedExprs).build()

    // The key is LOST because STRING->INT is not injective
    assertEquals(toBitSet(), mq.getUpsertKeys(narrowedProject))
  }

  @Test
  def testGetUpsertKeysOnProjectInjectiveBytesToStringCast(): Unit = {
    // VARCHAR(100) -> VARBINARY(400) is injective: 400 bytes covers the worst-case UTF-8
    // expansion (100 chars * 4 bytes), so the key survives.
    val keyedByString = castField(studentLogicalScan, 0, typeFactory.createSqlType(VARCHAR, 100))
    val keyedByBytes = castField(keyedByString, 0, typeFactory.createSqlType(VARBINARY, 400))
    assertEquals(toBitSet(Array(0)), mq.getUpsertKeys(keyedByBytes))

    // VARBINARY(400) -> VARCHAR(400) is injective, so the key survives.
    val keyedByStringAgain = castField(keyedByBytes, 0, typeFactory.createSqlType(VARCHAR, 400))
    assertEquals(toBitSet(Array(0)), mq.getUpsertKeys(keyedByStringAgain))
  }

  @Test
  def testGetUpsertKeysOnProjectBytesToStringCastLosesKeyInLegacyMode(): Unit = {
    // Legacy mode replaces invalid UTF-8 with U+FFFD, so distinct bytes can collide and the cast
    // is no longer injective.
    tableConfig.set(
      ExecutionConfigOptions.TABLE_EXEC_LEGACY_BYTES_TO_STRING_CAST,
      Boolean.box(true))

    val keyedByString = castField(studentLogicalScan, 0, typeFactory.createSqlType(VARCHAR, 100))
    val keyedByBytes = castField(keyedByString, 0, typeFactory.createSqlType(VARBINARY, 400))
    val keyedByStringAgain = castField(keyedByBytes, 0, typeFactory.createSqlType(VARCHAR, 400))

    assertEquals(toBitSet(), mq.getUpsertKeys(keyedByStringAgain))
  }

  /**
   * Projects `input` with the field at `fieldIndex` cast to `targetType` and all other fields
   * passed through unchanged, preserving the input field names.
   */
  private def castField(
      input: RelNode,
      fieldIndex: Int,
      targetType: RelDataType): LogicalProject = {
    val rowType = input.getRowType
    val exprs: Seq[RexNode] = (0 until rowType.getFieldCount).map {
      i =>
        val ref = RexInputRef.of(i, rowType)
        if (i == fieldIndex) rexBuilder.makeCast(targetType, ref) else ref
    }
    LogicalProject.create(
      input,
      Collections.emptyList[RelHint](),
      exprs.asJava,
      rowType.getFieldNames)
  }

  @Test
  def testGetUpsertKeysOnFilter(): Unit = {
    assertEquals(toBitSet(Array(0)), mq.getUpsertKeys(logicalFilter))
  }

  @Test
  def testGetUpsertKeysOnWatermark(): Unit = {
    assertEquals(toBitSet(Array(0)), mq.getUpsertKeys(logicalWatermarkAssigner))
  }

  @Test
  def testGetUpsertKeysOnMiniBatchAssigner(): Unit = {
    assertEquals(toBitSet(Array(0)), mq.getUpsertKeys(streamMiniBatchAssigner))
  }

  @Test
  def testGetUpsertKeysOnCalc(): Unit = {
    relBuilder.push(studentLogicalScan)
    // id < 100
    val expr = relBuilder.call(LESS_THAN, relBuilder.field(0), relBuilder.literal(100))
    val calc1 = createLogicalCalc(
      studentLogicalScan,
      logicalProject.getRowType,
      logicalProject.getProjects,
      java.util.List.of[RexNode](expr))
    assertEquals(toBitSet(Array(0)), mq.getUpsertKeys(logicalCalc))

    // id=1, id, cast(id AS bigint not null), cast(id AS int), $1
    val exprs = java.util.List.of(
      relBuilder.call(EQUALS, relBuilder.field(0), relBuilder.literal(1)),
      relBuilder.field(0),
      rexBuilder.makeCast(longType, relBuilder.field(0)),
      rexBuilder.makeCast(intType, relBuilder.field(0)),
      relBuilder.field(1)
    )
    val rowType = relBuilder.project(exprs).build().getRowType
    val calc2 =
      createLogicalCalc(studentLogicalScan, rowType, exprs, java.util.List.of[RexNode](expr))
    // INT -> BIGINT is an injective cast, so position 2 is now also an upsert key
    assertEquals(toBitSet(Array(1), Array(2)), mq.getUpsertKeys(calc2))
  }

  @Test
  def testGetUpsertKeysOnExpand(): Unit = {
    Array(logicalExpand, flinkLogicalExpand, batchExpand, streamExpand).foreach {
      expand => assertEquals(toBitSet(Array(0, 7)), mq.getUpsertKeys(expand))
    }

    val expandProjects = ExpandUtil.createExpandProjects(
      studentLogicalScan.getCluster.getRexBuilder,
      studentLogicalScan.getRowType,
      ImmutableBitSet.of(0, 1, 2, 3),
      ImmutableList.of(
        ImmutableBitSet.of(0),
        ImmutableBitSet.of(1),
        ImmutableBitSet.of(2),
        ImmutableBitSet.of(3)),
      Array.empty[Integer]
    )
    val expand = new LogicalExpand(
      cluster,
      studentLogicalScan.getTraitSet,
      studentLogicalScan,
      expandProjects,
      7)
    assertNull(mq.getUpsertKeys(expand))
  }

  @Test
  def testGetUpsertKeysOnExchange(): Unit = {
    Array(batchExchange, streamExchange).foreach {
      exchange => assertEquals(toBitSet(), mq.getUpsertKeys(exchange))
    }

    Array(batchExchangeById, streamExchangeById).foreach {
      exchange => assertEquals(toBitSet(Array(0)), mq.getUpsertKeys(exchange))
    }
  }

  @Test
  def testGetUpsertKeysOnRank(): Unit = {
    Array(logicalRank, flinkLogicalRank, batchLocalRank, batchGlobalRank, streamRank).foreach {
      rank => assertEquals(toBitSet(), mq.getUpsertKeys(rank))
    }

    Array(
      logicalRankById,
      flinkLogicalRankById,
      batchLocalRankById,
      batchGlobalRankById,
      streamRankById).foreach(rank => assertEquals(toBitSet(Array(0)), mq.getUpsertKeys(rank)))

    Array(logicalRowNumber, flinkLogicalRowNumber, streamRowNumber)
      .foreach(rank => assertEquals(toBitSet(Array(7)), mq.getUpsertKeys(rank)))
  }

  @Test
  def testGetUpsertKeysOnSort(): Unit = {
    def testWithoutKey(rel: RelNode): Unit = {
      assertEquals(toBitSet(), mq.getUpsertKeys(rel))
    }

    def testWithKey(rel: RelNode): Unit = {
      assertEquals(toBitSet(Array(0)), mq.getUpsertKeys(rel))
    }

    testWithoutKey(logicalSort)
    testWithoutKey(flinkLogicalSort)
    testWithoutKey(batchSort)
    testWithoutKey(streamSort)
    testWithoutKey(logicalSortLimit)
    testWithoutKey(flinkLogicalSortLimit)
    testWithoutKey(batchSortLimit)
    testWithoutKey(streamSortLimit)
    testWithoutKey(batchGlobalSortLimit)
    testWithoutKey(batchLocalSortLimit)

    testWithKey(logicalSortById)
    testWithKey(flinkLogicalSortById)
    testWithKey(batchSortById)
    testWithKey(streamSortById)
    testWithKey(logicalSortLimitById)
    testWithKey(flinkLogicalSortLimitById)
    testWithKey(batchSortLimitById)
    testWithKey(streamSortLimitById)
    testWithKey(batchGlobalSortLimitById)
    testWithKey(batchLocalSortLimitById)

    testWithKey(logicalLimit)
    testWithKey(flinkLogicalLimit)
    testWithKey(batchLimit)
    testWithKey(streamLimit)
  }

  @Test
  def testGetUpsertKeysOnStreamExecDeduplicate(): Unit = {
    assertEquals(toBitSet(Array(1)), mq.getUpsertKeys(streamProcTimeDeduplicateFirstRow))
    assertEquals(toBitSet(Array(1, 2)), mq.getUpsertKeys(streamProcTimeDeduplicateLastRow))
    assertEquals(toBitSet(Array(1)), mq.getUpsertKeys(streamRowTimeDeduplicateFirstRow))
    assertEquals(toBitSet(Array(1, 2)), mq.getUpsertKeys(streamRowTimeDeduplicateLastRow))
  }

  @Test
  def testGetUpsertKeysOnStreamExecChangelogNormalize(): Unit = {
    assertEquals(toBitSet(Array(1, 0)), mq.getUpsertKeys(streamChangelogNormalize))
  }

  @Test
  def testGetUpsertKeysOnStreamExecDropUpdateBeforeAndChangelogFilter(): Unit = {
    Array(streamDropUpdateBefore, streamChangelogFilter).foreach {
      rel => assertEquals(toBitSet(Array(0)), mq.getUpsertKeys(rel))
    }
  }

  @Test
  def testGetUpsertKeysOnAggregate(): Unit = {
    Array(
      logicalAgg,
      flinkLogicalAgg,
      batchGlobalAggWithLocal,
      batchGlobalAggWithoutLocal,
      streamGlobalAggWithLocal,
      streamGlobalAggWithoutLocal).foreach {
      agg => assertEquals(toBitSet(Array(0)), mq.getUpsertKeys(agg))
    }
    assertNull(mq.getUpsertKeys(batchLocalAgg))
    assertNull(mq.getUpsertKeys(streamLocalAgg))

    Array(
      logicalAggWithAuxGroup,
      flinkLogicalAggWithAuxGroup,
      batchGlobalAggWithLocalWithAuxGroup,
      batchGlobalAggWithoutLocalWithAuxGroup).foreach {
      agg => assertEquals(toBitSet(Array(0)), mq.getUpsertKeys(agg))
    }
    assertNull(mq.getUpsertKeys(batchLocalAggWithAuxGroup))
  }

  @Test
  def testGetUpsertKeysOnWindowAgg(): Unit = {
    Array(
      logicalWindowAgg,
      flinkLogicalWindowAgg,
      batchGlobalWindowAggWithoutLocalAgg,
      batchGlobalWindowAggWithLocalAgg).foreach {
      agg =>
        assertEquals(
          ImmutableSet.of(
            ImmutableBitSet.of(0, 1, 3),
            ImmutableBitSet.of(0, 1, 4),
            ImmutableBitSet.of(0, 1, 5),
            ImmutableBitSet.of(0, 1, 6)),
          mq.getUpsertKeys(agg))
    }
    assertNull(mq.getUpsertKeys(batchLocalWindowAgg))

    Array(
      logicalWindowAggWithAuxGroup,
      flinkLogicalWindowAggWithAuxGroup,
      batchGlobalWindowAggWithoutLocalAggWithAuxGroup,
      batchGlobalWindowAggWithLocalAggWithAuxGroup
    ).foreach {
      agg =>
        assertEquals(
          ImmutableSet.of(
            ImmutableBitSet.of(0, 3),
            ImmutableBitSet.of(0, 4),
            ImmutableBitSet.of(0, 5),
            ImmutableBitSet.of(0, 6)),
          mq.getUpsertKeys(agg))
    }
    assertNull(mq.getUpsertKeys(batchLocalWindowAggWithAuxGroup))
  }

  @Test
  def testGetUpsertKeysOnOverAgg(): Unit = {
    Array(flinkLogicalOverAgg, batchOverAgg, streamOverAgg).foreach {
      agg => assertEquals(toBitSet(), mq.getUpsertKeys(agg))
    }

    assertEquals(toBitSet(Array(0)), mq.getUpsertKeys(streamOverAggById))
  }

  @Test
  def testGetUpsertKeysOnJoin(): Unit = {
    assertEquals(
      toBitSet(Array(1), Array(5), Array(1, 5), Array(5, 6), Array(1, 5, 6)),
      mq.getUpsertKeys(logicalInnerJoinOnUniqueKeys))
    assertEquals(toBitSet(), mq.getUpsertKeys(logicalInnerJoinNotOnUniqueKeys))
    assertEquals(toBitSet(), mq.getUpsertKeys(logicalInnerJoinOnRHSUniqueKeys))
    assertEquals(toBitSet(), mq.getUpsertKeys(logicalInnerJoinWithoutEquiCond))
    assertEquals(toBitSet(), mq.getUpsertKeys(logicalInnerJoinWithEquiAndNonEquiCond))

    assertEquals(
      toBitSet(Array(1), Array(1, 5), Array(1, 5, 6)),
      mq.getUpsertKeys(logicalLeftJoinOnUniqueKeys))
    assertEquals(toBitSet(), mq.getUpsertKeys(logicalLeftJoinNotOnUniqueKeys))
    assertEquals(toBitSet(), mq.getUpsertKeys(logicalLeftJoinOnRHSUniqueKeys))
    assertEquals(toBitSet(), mq.getUpsertKeys(logicalLeftJoinWithoutEquiCond))
    assertEquals(toBitSet(), mq.getUpsertKeys(logicalLeftJoinWithEquiAndNonEquiCond))

    assertEquals(
      toBitSet(Array(5), Array(1, 5), Array(5, 6), Array(1, 5, 6)),
      mq.getUpsertKeys(logicalRightJoinOnUniqueKeys))
    assertEquals(toBitSet(), mq.getUpsertKeys(logicalRightJoinNotOnUniqueKeys))
    assertEquals(toBitSet(), mq.getUpsertKeys(logicalRightJoinOnLHSUniqueKeys))
    assertEquals(toBitSet(), mq.getUpsertKeys(logicalRightJoinWithoutEquiCond))
    assertEquals(toBitSet(), mq.getUpsertKeys(logicalRightJoinWithEquiAndNonEquiCond))

    assertEquals(
      toBitSet(Array(1, 5), Array(1, 5, 6)),
      mq.getUpsertKeys(logicalFullJoinOnUniqueKeys))
    assertEquals(toBitSet(), mq.getUpsertKeys(logicalFullJoinNotOnUniqueKeys))
    assertEquals(toBitSet(), mq.getUpsertKeys(logicalFullJoinOnRHSUniqueKeys))
    assertEquals(toBitSet(), mq.getUpsertKeys(logicalFullJoinWithoutEquiCond))
    assertEquals(toBitSet(), mq.getUpsertKeys(logicalFullJoinWithEquiAndNonEquiCond))

    assertEquals(toBitSet(Array(1)), mq.getUpsertKeys(logicalSemiJoinOnUniqueKeys))
    assertEquals(toBitSet(), mq.getUpsertKeys(logicalSemiJoinNotOnUniqueKeys))
    assertNull(mq.getUpsertKeys(logicalSemiJoinOnRHSUniqueKeys))
    assertEquals(toBitSet(Array(1)), mq.getUpsertKeys(logicalSemiJoinWithoutEquiCond))
    assertEquals(toBitSet(Array(1)), mq.getUpsertKeys(logicalSemiJoinWithEquiAndNonEquiCond))

    assertEquals(toBitSet(Array(1)), mq.getUpsertKeys(logicalAntiJoinOnUniqueKeys))
    assertEquals(toBitSet(), mq.getUpsertKeys(logicalAntiJoinNotOnUniqueKeys))
    assertNull(mq.getUpsertKeys(logicalAntiJoinOnRHSUniqueKeys))
    assertEquals(toBitSet(Array(1)), mq.getUpsertKeys(logicalAntiJoinWithoutEquiCond))
    assertEquals(toBitSet(), mq.getUpsertKeys(logicalAntiJoinWithEquiAndNonEquiCond))
  }

  @Test
  def testGetUpsertKeysOnLookupJoin(): Unit = {
    Array(batchLookupJoin, streamLookupJoin).foreach {
      join => assertEquals(toBitSet(), mq.getUpsertKeys(join))
    }
  }

  @Test
  def testGetUpsertKeysOnLookupJoinWithPk(): Unit = {
    Array(batchLookupJoinWithPk, streamLookupJoinWithPk).foreach {
      join => assertEquals(toBitSet(Array(7), Array(0, 7), Array(0)), mq.getUpsertKeys(join))
    }
  }

  @Test
  def testGetUpsertKeysOnLookupJoinNotContainsPk(): Unit = {
    Array(batchLookupJoinNotContainsPk, streamLookupJoinNotContainsPk).foreach {
      join => assertEquals(toBitSet(), mq.getUpsertKeys(join))
    }
  }

  @Test
  def testGetUpsertKeysOnSetOp(): Unit = {
    Array(logicalUnionAll, logicalIntersectAll, logicalMinusAll).foreach {
      setOp => assertEquals(toBitSet(), mq.getUpsertKeys(setOp))
    }

    Array(logicalUnion, logicalIntersect, logicalMinus).foreach {
      setOp => assertEquals(toBitSet(Array(0, 1, 2, 3, 4)), mq.getUpsertKeys(setOp))
    }
  }

  @Test
  def testGetUpsertKeysOnDefault(): Unit = {
    assertNull(mq.getUpsertKeys(testRel))
  }

  @Test
  def testGetUpsertKeysOnIntermediateScan(): Unit = {
    assertEquals(toBitSet(Array(0)), mq.getUpsertKeys(intermediateScan))
  }

  @Test
  def testGetUpsertKeysOnTableScanWithImmutableCols(): Unit = {
    // Immutable columns: {0, 1, 2} (PK 'a' + immutable 'c', 'd')
    assertEquals(
      toBitSet(Array(0), Array(0, 1, 2)),
      mq.getUpsertKeys(tableWithImmutableColsLogicalScan))
  }

  @Test
  def testGetUpsertKeysOnExchangeWithImmutableCols(): Unit = {
    // Hash exchange on column 1 (c, immutable)
    val hash1 = FlinkRelDistribution.hash(Array(1), requireStrict = true)
    val exchange1 = new StreamPhysicalExchange(
      cluster,
      streamPhysicalTraits.replace(hash1),
      tableWithImmutableColsStreamScan,
      hash1)
    assertEquals(toBitSet(Array(0), Array(0, 1, 2)), mq.getUpsertKeys(exchange1))

    // Hash exchange on column 3 (rowtime, NOT immutable)
    val hash3 = FlinkRelDistribution.hash(Array(3), requireStrict = true)
    val exchange3 = new StreamPhysicalExchange(
      cluster,
      streamPhysicalTraits.replace(hash3),
      tableWithImmutableColsStreamScan,
      hash3)
    assertEquals(toBitSet(), mq.getUpsertKeys(exchange3))
  }

  @Test
  def testGetUpsertKeysOnSortWithImmutableCols(): Unit = {
    // Sort on column 1 (c, immutable)
    relBuilder.push(tableWithImmutableColsLogicalScan)
    val sort1 = relBuilder.sort(relBuilder.field(1)).build()
    assertEquals(toBitSet(Array(0), Array(0, 1, 2)), mq.getUpsertKeys(sort1))

    // Sort on column 3 (rowtime, NOT immutable)
    relBuilder.push(tableWithImmutableColsLogicalScan)
    val sort3 = relBuilder.sort(relBuilder.field(3)).build()
    assertEquals(toBitSet(), mq.getUpsertKeys(sort3))
  }

  @Test
  def testGetUpsertKeysOnRankWithImmutableCols(): Unit = {
    def buildRank(partitionKey: Int): RelNode = {
      val hash = FlinkRelDistribution.hash(Array(partitionKey), requireStrict = true)
      val exchange = new StreamPhysicalExchange(
        cluster,
        tableWithImmutableColsStreamScan.getTraitSet.replace(hash),
        tableWithImmutableColsStreamScan,
        hash)
      new StreamPhysicalRank(
        cluster,
        streamPhysicalTraits,
        exchange,
        ImmutableBitSet.of(partitionKey),
        RelCollations.of(2),
        RankType.RANK,
        new ConstantRankRange(1, 5),
        new RelDataTypeFieldImpl("rk", 4, longType),
        false,
        RankProcessStrategy.UNDEFINED_STRATEGY,
        false
      )
    }

    // Rank partitioned by column 1 (c, immutable)
    val rank1 = buildRank(1)
    assertEquals(toBitSet(Array(0), Array(0, 1, 2)), mq.getUpsertKeys(rank1))

    // Rank partitioned by column 3 (rowtime, NOT immutable)
    val rank3 = buildRank(3)
    assertEquals(toBitSet(), mq.getUpsertKeys(rank3))
  }

  @Test
  def testGetUpsertKeysOnRowNumberRank(): Unit = {
    // Input (a, c, d, rowtime) has upsert keys {a} and {a, c, d}, c and d are immutable
    def buildRowNumber(
        partitionKey: Int,
        rankRange: ConstantRankRange,
        outputRankNumber: Boolean): RelNode = {
      val hash = FlinkRelDistribution.hash(Array(partitionKey), requireStrict = true)
      val exchange = new StreamPhysicalExchange(
        cluster,
        tableWithImmutableColsStreamScan.getTraitSet.replace(hash),
        tableWithImmutableColsStreamScan,
        hash)
      new StreamPhysicalRank(
        cluster,
        streamPhysicalTraits,
        exchange,
        ImmutableBitSet.of(partitionKey),
        RelCollations.of(2),
        RankType.ROW_NUMBER,
        rankRange,
        new RelDataTypeFieldImpl("rn", 4, longType),
        outputRankNumber,
        RankProcessStrategy.UNDEFINED_STRATEGY,
        false
      )
    }
    val top3 = new ConstantRankRange(1, 3)
    val ranks2To3 = new ConstantRankRange(2, 3)

    // Per-row changes keep all input upsert keys
    assertEquals(
      toBitSet(Array(0), Array(0, 1, 2)),
      mq.getUpsertKeys(buildRowNumber(1, top3, false)))

    // Per-rank changes keep only the input upsert keys that are part of the partition key
    assertEquals(toBitSet(Array(1, 4)), mq.getUpsertKeys(buildRowNumber(1, top3, true)))
    assertEquals(toBitSet(Array(0), Array(0, 4)), mq.getUpsertKeys(buildRowNumber(0, top3, true)))
    assertEquals(toBitSet(), mq.getUpsertKeys(buildRowNumber(1, ranks2To3, false)))
    assertEquals(toBitSet(Array(0)), mq.getUpsertKeys(buildRowNumber(0, ranks2To3, false)))

    // Window Top-N is insert-only and keeps all input upsert keys
    val singleton = FlinkRelDistribution.SINGLETON
    val windowRank = new StreamPhysicalWindowRank(
      cluster,
      streamPhysicalTraits,
      new StreamPhysicalExchange(
        cluster,
        studentStreamScan.getTraitSet.replace(singleton),
        studentStreamScan,
        singleton),
      ImmutableBitSet.of(),
      RelCollations.of(4),
      RankType.ROW_NUMBER,
      top3,
      new RelDataTypeFieldImpl("rn", 7, longType),
      true,
      new WindowAttachedWindowingStrategy(tumbleWindowSpec, timeAttributeType, 5, 6)
    )
    assertEquals(toBitSet(Array(0), Array(7)), mq.getUpsertKeys(windowRank))
  }

  @Test
  def testGetUpsertKeysOnOverAggWithImmutableCols(): Unit = {
    def buildOverAgg(partitionKey: Int): RelNode = {
      val inputRowType = tableWithImmutableColsStreamScan.getRowType
      val rowtimeType = inputRowType.getFieldList.get(3).getType

      val group = new Window.Group(
        ImmutableBitSet.of(partitionKey),
        true,
        RexWindowBounds.create(SqlWindow.createUnboundedPreceding(new SqlParserPos(0, 0)), null),
        RexWindowBounds.create(SqlWindow.createCurrentRow(new SqlParserPos(0, 0)), null),
        null,
        RelCollations.of(
          new RelFieldCollation(
            2,
            RelFieldCollation.Direction.ASCENDING,
            RelFieldCollation.NullDirection.FIRST)),
        ImmutableList.of(
          new Window.RexWinAggCall(
            MAX,
            rowtimeType,
            ImmutableList.of[RexNode](new RexInputRef(3, rowtimeType)),
            0,
            false,
            false
          )
        )
      )

      val outputBuilder = typeFactory.builder()
      inputRowType.getFieldList.forEach(f => outputBuilder.add(f.getName, f.getType))
      outputBuilder.add("max_rowtime", rowtimeType)
      val outputRowType = outputBuilder.build()

      val logicalOverAgg = new FlinkLogicalOverAggregate(
        cluster,
        flinkLogicalTraits,
        tableWithImmutableColsLogicalScan,
        ImmutableList.of(),
        outputRowType,
        ImmutableList.of(group)
      )

      val hash = FlinkRelDistribution.hash(Array(partitionKey), requireStrict = true)
      val exchange = new StreamPhysicalExchange(
        cluster,
        tableWithImmutableColsStreamScan.getTraitSet.replace(hash),
        tableWithImmutableColsStreamScan,
        hash)

      new StreamPhysicalOverAggregate(
        cluster,
        streamPhysicalTraits,
        exchange,
        outputRowType,
        logicalOverAgg
      )
    }

    // Over agg partitioned by column 1 (c, immutable)
    val over1 = buildOverAgg(1)
    assertEquals(toBitSet(Array(0), Array(0, 1, 2)), mq.getUpsertKeys(over1))

    // Over agg partitioned by column 3 (rowtime, NOT immutable)
    val over3 = buildOverAgg(3)
    assertEquals(toBitSet(), mq.getUpsertKeys(over3))
  }

  @Test
  def testGetUpsertKeysOnSemiAntiJoinWithImmutableCols(): Unit = {
    // SEMI join on left.c(1) = right.c(1)
    // Left upsert keys: {{0}, {0,1,2}}, left immutable: {0,1,2}
    val join1 = relBuilder
      .scan("projected_table_source_table_with_immutable_cols")
      .scan("projected_table_source_table_with_immutable_cols")
      .join(
        JoinRelType.SEMI,
        relBuilder.call(EQUALS, relBuilder.field(2, 0, 1), relBuilder.field(2, 1, 1)))
      .build()
    assertEquals(toBitSet(Array(0), Array(0, 1, 2)), mq.getUpsertKeys(join1))
  }

  @Test
  def testGetUpsertKeysOnInnerJoinWithImmutableCols(): Unit = {
    // Inner join on left.c(1) = right.c(1)
    // Both sides: upsert keys = {{0}, {0,1,2}}, immutable = {0,1,2}
    // filterKeys on both sides with join key {1}: both retain {{0}, {0,1,2}}
    // Neither side is unique on {1}, so only concatenated keys survive
    // Right shifted by 4: {{4}, {4,5,6}}
    // Concat: {0}x{4}, {0}x{4,5,6}, {0,1,2}x{4}, {0,1,2}x{4,5,6}
    val join = relBuilder
      .scan("projected_table_source_table_with_immutable_cols")
      .scan("projected_table_source_table_with_immutable_cols")
      .join(
        JoinRelType.INNER,
        relBuilder.call(EQUALS, relBuilder.field(2, 0, 1), relBuilder.field(2, 1, 1)))
      .build()
    assertEquals(
      toBitSet(Array(0, 4), Array(0, 4, 5, 6), Array(0, 1, 2, 4), Array(0, 1, 2, 4, 5, 6)),
      mq.getUpsertKeys(join))
  }

  private def toBitSet(keys: Array[Int]*): java.util.Set[ImmutableBitSet] = {
    keys.map(k => ImmutableBitSet.of(k: _*)).toSet.asJava
  }
}
