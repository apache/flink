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
package org.apache.flink.table.planner.plan.utils

import org.apache.flink.table.api.ValidationException
import org.apache.flink.table.planner.codegen.CodeGenException
import org.apache.flink.table.planner.codegen.MatchCodeGenerator.ALL_PATTERN_VARIABLE
import org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable
import org.apache.flink.table.planner.plan.logical.MatchRecognize
import org.apache.flink.table.planner.plan.nodes.exec.spec.{MatchSpec, PartitionSpec}

import _root_.scala.collection.JavaConversions._
import org.apache.calcite.rex.{RexCall, RexNode, RexNodeAndFieldIndex, RexPatternFieldRef}
import org.apache.calcite.sql.fun.SqlStdOperatorTable

object MatchUtil {

  class AggregationPatternVariableFinder extends RexDefaultVisitor[Option[String]] {

    override def visitPatternFieldRef(patternFieldRef: RexPatternFieldRef): Option[String] = Some(
      patternFieldRef.getAlpha)

    override def visitCall(call: RexCall): Option[String] = {
      if (call.operands.size() == 0) {
        Some(ALL_PATTERN_VARIABLE)
      } else {
        call.operands
          .map(n => n.accept(this))
          .reduce(
            (op1, op2) =>
              (op1, op2) match {
                case (None, None) => None
                case (x, None) => x
                case (None, x) => x
                case (Some(var1), Some(var2)) if var1.equals(var2) =>
                  Some(var1)
                case _ =>
                  throw new ValidationException(
                    s"Aggregation must be applied to a single pattern " +
                      s"variable. Malformed expression: $call")
              })
      }
    }

    override def visitNode(rexNode: RexNode): Option[String] = None

    override def visitNodeAndFieldIndex(nodeAndFieldIndex: RexNodeAndFieldIndex): Option[String] = {
      throw new CodeGenException("RexNodeAndFieldIndex are not supported yet.")
    }
  }

  /** Convert [[MatchRecognize]] to [[MatchSpec]]. */
  def createMatchSpec(logicalMatch: MatchRecognize): MatchSpec = {
    new MatchSpec(
      logicalMatch.pattern,
      logicalMatch.patternDefinitions,
      logicalMatch.measures,
      logicalMatch.after,
      logicalMatch.subsets,
      logicalMatch.allRows,
      new PartitionSpec(logicalMatch.partitionKeys.toArray),
      SortUtil.getSortSpec(logicalMatch.orderKeys.getFieldCollations),
      logicalMatch.interval
    )
  }

  def isMatchTimeIndicator(rex: RexNode): Boolean = {
    rex match {
      case call: RexCall =>
        call.getOperator match {
          case FlinkSqlOperatorTable.MATCH_PROCTIME | FlinkSqlOperatorTable.MATCH_ROWTIME => true
          case _ => false
        }
      case _ => false
    }
  }

  def isFinalOnMatchTimeIndicator(rex: RexNode): Boolean = {
    rex match {
      case call: RexCall =>
        call.getOperator match {
          case SqlStdOperatorTable.FINAL =>
            call.getOperands.size == 1 && isMatchTimeIndicator(call.getOperands.head)
          case _ => false
        }
      case _ => false
    }
  }

  def isMatchRowTimeWithoutArgs(rex: RexNode): Boolean = {
    rex match {
      case call: RexCall =>
        call.getOperator match {
          case FlinkSqlOperatorTable.MATCH_ROWTIME => call.getOperands.isEmpty
          case _ => false
        }
      case _ => false
    }
  }

  def isFinalOnMatchRowTimeWithoutArgs(rex: RexNode): Boolean = {
    rex match {
      case call: RexCall =>
        call.getOperator match {
          case SqlStdOperatorTable.FINAL =>
            call.getOperands.size == 1 && isMatchRowTimeWithoutArgs(call.getOperands.head)
          case _ => false
        }
      case _ => false
    }
  }

  def optionalAfterGreedyMessage(optional: String, greedy: String): String =
    s"The pattern variable '$optional' with the quantifier ?, ??, * or *? directly after " +
      s"the greedy pattern variable '$greedy' is not supported yet."

  // ? and *, which CEP builds with optional()
  def isOptionalQuantifier(start: Long, end: Long): Boolean =
    start == 0 && (end == 1 || end == -1)

  // the quantifiers CEP builds with greedy()
  def isGreedyQuantifier(start: Long, end: Long, greedy: Boolean): Boolean =
    greedy && start != end && !(start == 0 && end == 1)
}
