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

import org.apache.flink.table.api.TableException
import org.apache.flink.table.connector.source.abilities.SupportsProjectionPushDown

import org.apache.calcite.plan.RelOptUtil
import org.apache.calcite.rel.`type`.{RelDataType, RelDataTypeFactory}
import org.apache.calcite.rel.core.JoinRelType
import org.apache.calcite.rex._
import org.apache.calcite.sql.validate.SqlValidatorUtil

import java.util.{ArrayList => JArrayList, LinkedHashMap => JLinkedHashMap, LinkedList => JLinkedList, List => JList}

import scala.collection.JavaConversions._
import scala.collection.JavaConverters._

/**
 * [[NestedColumn]] is a tree node to build the used nested fields tree. For non-nested field, it is
 * a single node in the tree.
 *
 * @param name
 *   The name of the fields in the origin schema
 * @param indexInOriginSchema
 *   The index of the field in the origin schema. It only works for the RowType.
 * @param originFieldType
 *   The type of the field. It is useful when rewriting the projections.
 * @param isLeaf
 *   Mark the field is the leaf node in the tree.
 * @param children
 *   Store the children of the field. It's safe to use name as the index because name is unique in
 *   every level. It uses the LinkedHashMap to keep the insert order. In some cases, it can reduce
 *   the cost of the reorder of the fields in query.
 * @param indexOfLeafInNewSchema
 *   It is used by the leaf node to memorize the index in the new schema. For non-leaf node the
 *   value is always -1.
 */
class NestedColumn(
    val name: String,
    val indexInOriginSchema: Int,
    val originFieldType: RelDataType,
    val children: JLinkedHashMap[String, NestedColumn] = new JLinkedHashMap[String, NestedColumn](),
    var isLeaf: Boolean = false,
    var indexOfLeafInNewSchema: Int = -1) {

  def addChild(field: NestedColumn): Unit = {
    if (!children.contains(field.name)) {
      isLeaf = false
      children.put(field.name, field)
    }
  }

  def markLeaf(): Unit = {
    isLeaf = true
    children.clear()
  }

  def setIndexOfLeafInNewSchema(index: Int): Unit = {
    indexOfLeafInNewSchema = index
  }
}

/**
 * [[NestedSchema]] could be regard as a table schema that represents a table's structure with field
 * names and data types. It uses a LinkedHashMap to store the pairs of name: String and column:
 * RexNodeNestedField.
 *
 * @param inputRowType
 *   The data type of the origin schema.
 * @param columns
 *   Fields in the origin schema are used by the query.
 */
class NestedSchema(
    val inputRowType: RelDataType,
    val columns: JLinkedHashMap[String, NestedColumn] = new JLinkedHashMap[String, NestedColumn]) {}

/**
 * Result of [[NestedProjectionUtil.rewriteForJoin]].
 *
 * @param leftProjects
 *   expressions over the left join input, one per used leaf of the left side
 * @param rightProjects
 *   expressions over the right join input, one per used leaf of the right side
 * @param rewrittenProjects
 *   the project expressions above the join, rewritten to read the output of `leftProjects ++
 *   rightProjects`
 * @param rewrittenCondition
 *   the join condition, rewritten to read the output of `leftProjects ++ rightProjects`
 */
case class JoinNestedProjectionResult(
    leftProjects: JList[RexNode],
    rightProjects: JList[RexNode],
    rewrittenProjects: JList[RexNode],
    rewrittenCondition: RexNode)

/**
 * Result of [[NestedProjectionUtil.rewriteForFilter]].
 *
 * @param inputProjects
 *   expressions over the filter input, one per used leaf
 * @param rewrittenProjects
 *   the project expressions above the filter, rewritten to read the output of `inputProjects`
 * @param rewrittenCondition
 *   the filter condition, rewritten to read the output of `inputProjects`
 */
case class FilterNestedProjectionResult(
    inputProjects: JList[RexNode],
    rewrittenProjects: JList[RexNode],
    rewrittenCondition: RexNode)

object NestedProjectionUtil {

  /**
   * It will uses the RexNodes to build a tree of the used fields. It uses a visitor to visit the
   * operands of the expression. For input ref, it sits on the top level of the schema and it is the
   * direct child of the root. For field access, it first decompose the field into a list and then
   * create the node for every node in the list.
   *
   * In some situation, it will delete node. For example, the input expressions are "$0.child" and
   * "$0". It will first create the intermediate node "$0" and leaf node "child". When coming to the
   * expression "$0", it indicate the query will use the whole fields "$0" rather than the child
   * "child" only. In this situation, it will mark the node "$0" as a leaf node and delete its
   * children.
   */
  def build(exprs: JList[RexNode], inputRowType: RelDataType): NestedSchema = {
    val schema = new NestedSchema(inputRowType)
    val visitor = new NestedSchemaExtractor(schema)
    for (expr <- exprs) {
      expr.accept(visitor)
    }
    schema
  }

  /**
   * After the projection, the used fields location has been changed. If the node in the tree has
   * been labeled with the new index, it will rewrite the index in the old schema with the new
   * index.
   *
   * It uses a visitor to visit operands of the RexNode. If the type of operand is InputRef, it
   * still in the top level of the schema and get the location of the fields using map. If the type
   * of the operand is FieldAccess, it will first traverse to the top level of the field and iterate
   * every level of the field with the name in the RexNode. For more details, please refer to
   * NestedFieldReWriter.
   */
  def rewrite(exprs: JList[RexNode], schema: NestedSchema, builder: RexBuilder): JList[RexNode] = {
    val writer = new NestedSchemaRewriter(schema, builder, null)
    exprs.map(_.accept(writer)).toList.asJava
  }

  /**
   * Like [[rewrite]], but types each rewritten leaf reference with
   * `leafTypes(indexOfLeafInNewSchema)` instead of the leaf's declared type. The declared type
   * ignores the nullability that a nullable enclosing struct (or an outer join) adds to the
   * projected column.
   */
  def rewrite(
      exprs: JList[RexNode],
      schema: NestedSchema,
      builder: RexBuilder,
      leafTypes: JList[RelDataType]): JList[RexNode] = {
    val writer = new NestedSchemaRewriter(schema, builder, leafTypes)
    exprs.map(_.accept(writer)).toList.asJava
  }

  /**
   * It will label the index of the leaf node in the new schema with the insert order rather than
   * the natural order of the name and output the path to the every leaf node. The paths are useful
   * for interface [[SupportsProjectionPushDown]] and test(debug).
   */
  def convertToIndexArray(root: NestedSchema): Array[Array[Int]] = {
    val allPaths = new JLinkedList[Array[Int]]()
    val path = new JLinkedList[Int]()
    root.columns.foldLeft(0) {
      case (newIndex, (_, column)) =>
        traverse(column, newIndex, path, allPaths)
    }
    allPaths.toArray(new Array[Array[Int]](0))
  }

  def createNestedColumnLeaf(
      name: String,
      indexInOriginSchema: Int,
      originFieldType: RelDataType): NestedColumn = {
    new NestedColumn(name, indexInOriginSchema, originFieldType, isLeaf = true)
  }

  /**
   * Prepares pushing the nested field accesses of ROW columns to projects below a join.
   *
   * `projects` are the expressions of the project above the join and `condition` is the join
   * condition. Both read the columns of the left input followed by the columns of the right input.
   * For a SEMI or ANTI join, whose output has no right columns, `projects` read only left columns.
   * The method finds the nested fields they access and returns one projection per join input that
   * outputs these nested fields as flat columns. It also rewrites `projects` and `condition` to
   * read the flat columns instead of the ROW fields. The flat columns are numbered left input
   * first, then right input.
   *
   * ROW columns from which nested fields are accessed are replaced by the extracted fields. All
   * other top-level columns pass through as whole columns.
   *
   * The flat columns of the rewritten condition have the types of the projections below the join.
   * The rewritten projects read the join output, so the flat columns of a side that generates nulls
   * are nullable there.
   *
   * @param generatesNullsOnLeft
   *   true if the join type is an outer join that pads the left side with nulls (RIGHT or FULL)
   * @param generatesNullsOnRight
   *   true if the join type is an outer join that pads the right side with nulls (LEFT or FULL)
   */
  def rewriteForJoin(
      projects: JList[RexNode],
      condition: RexNode,
      leftRowType: RelDataType,
      rightRowType: RelDataType,
      generatesNullsOnLeft: Boolean,
      generatesNullsOnRight: Boolean,
      rexBuilder: RexBuilder): JoinNestedProjectionResult = {
    val exprs = new JArrayList[RexNode](projects)
    exprs.add(condition)
    val leftFieldCount = leftRowType.getFieldCount
    val joinRowType = inputsRowType(leftRowType, rightRowType, rexBuilder.getTypeFactory)
    // 1. Build the used-field tree over the columns of both inputs.
    val schema = buildWithUnusedColumns(exprs, joinRowType, rexBuilder)

    // 2. Partition top-level columns by side, ordered by their pos in the original join row type
    val leftCols = new JArrayList[NestedColumn]
    val rightCols = new JArrayList[NestedColumn]
    schema.columns.values().forEach {
      c => if (c.indexInOriginSchema < leftFieldCount) leftCols.add(c) else rightCols.add(c)
    }
    val byOriginIndex =
      java.util.Comparator.comparingInt[NestedColumn](c => c.indexInOriginSchema)
    java.util.Collections.sort(leftCols, byOriginIndex)
    java.util.Collections.sort(rightCols, byOriginIndex)

    // 3. Assign global new-schema leaf positions: all left leaves first (0..leftCnt-1),
    //    then right leaves (leftCnt..leftCnt+rightCnt-1). DFS in (sorted) column order.
    val leftCnt = assignLeafIndices(leftCols, startIndex = 0)
    val rightCnt = assignLeafIndices(rightCols, startIndex = leftCnt)

    // 4. Build the projection of each input over the input's own row type.
    val leftProjects = buildSideProjects(leftCols, leftRowType, indexShift = 0, leftCnt, rexBuilder)
    val rightProjects =
      buildSideProjects(rightCols, rightRowType, indexShift = -leftFieldCount, rightCnt, rexBuilder)

    // 5. Rewrite the condition and the projects to read the flat columns. A flat column has the
    //    type of the projection that produces it. The projects read the join output, where the
    //    columns of a null-generating side are nullable, so they get the nullable types.
    val typeFactory = rexBuilder.getTypeFactory
    val conditionLeafTypes = new JArrayList[RelDataType]
    conditionLeafTypes.addAll(leafTypes(leftProjects, nullable = false, typeFactory))
    conditionLeafTypes.addAll(leafTypes(rightProjects, nullable = false, typeFactory))
    val projectLeafTypes = new JArrayList[RelDataType]
    projectLeafTypes.addAll(leafTypes(leftProjects, generatesNullsOnLeft, typeFactory))
    projectLeafTypes.addAll(leafTypes(rightProjects, generatesNullsOnRight, typeFactory))

    val rewrittenProjects = rewrite(projects, schema, rexBuilder, projectLeafTypes)
    val rewrittenCondition =
      rewrite(
        java.util.Collections.singletonList(condition),
        schema,
        rexBuilder,
        conditionLeafTypes)
        .get(0)

    JoinNestedProjectionResult(leftProjects, rightProjects, rewrittenProjects, rewrittenCondition)
  }

  /**
   * Prepares pushing the nested field accesses of ROW columns to a project below a filter.
   *
   * `projects` are the expressions of the project above the filter and `condition` is the filter
   * condition. The method returns a projection of the filter input that outputs the nested fields
   * they access as flat columns, and rewrites `projects` and `condition` to read these columns.
   *
   * ROW columns from which nested fields are accessed are replaced by the extracted fields. All
   * other top-level columns pass through as whole columns, in their input order.
   */
  def rewriteForFilter(
      projects: JList[RexNode],
      condition: RexNode,
      inputRowType: RelDataType,
      rexBuilder: RexBuilder): FilterNestedProjectionResult = {
    val exprs = new JArrayList[RexNode](projects)
    exprs.add(condition)
    val schema = buildWithUnusedColumns(exprs, inputRowType, rexBuilder)

    val cols = new JArrayList[NestedColumn](schema.columns.values())
    java.util.Collections
      .sort(cols, java.util.Comparator.comparingInt[NestedColumn](c => c.indexInOriginSchema))
    val inputProjects = buildProject(cols, inputRowType, rexBuilder)

    // A filter does not change nullability, so the columns keep the types of the projection.
    val types = leafTypes(inputProjects, nullable = false, rexBuilder.getTypeFactory)
    val rewrittenProjects = rewrite(projects, schema, rexBuilder, types)
    val rewrittenCondition =
      rewrite(java.util.Collections.singletonList(condition), schema, rexBuilder, types).get(0)

    FilterNestedProjectionResult(inputProjects, rewrittenProjects, rewrittenCondition)
  }

  /**
   * Like [[build]], but also adds the top-level columns of `rowType` that no expression reads, as
   * whole columns, so that they pass through the projection unchanged.
   */
  private def buildWithUnusedColumns(
      exprs: JList[RexNode],
      rowType: RelDataType,
      rexBuilder: RexBuilder): NestedSchema = {
    val usedIndices = RelOptUtil.InputFinder.bits(exprs, null)
    val allColumns = new JArrayList[RexNode](exprs)
    rowType.getFieldList.foreach {
      field =>
        if (!usedIndices.get(field.getIndex)) {
          allColumns.add(rexBuilder.makeInputRef(field.getType, field.getIndex))
        }
    }
    build(allColumns, rowType)
  }

  /**
   * DFS-assign [[NestedColumn.indexOfLeafInNewSchema]] over the given columns (and their
   * descendants) starting at `startIndex`. Returns the number of leaf positions assigned.
   */
  private def assignLeafIndices(cols: JList[NestedColumn], startIndex: Int): Int = {
    var idx = startIndex
    cols.forEach(c => idx = assignLeafIndicesRec(c, idx))
    idx - startIndex
  }

  private def assignLeafIndicesRec(col: NestedColumn, startIndex: Int): Int = {
    if (col.isLeaf || col.children.isEmpty) {
      col.setIndexOfLeafInNewSchema(startIndex)
      startIndex + 1
    } else {
      var idx = startIndex
      col.children.values().forEach(child => idx = assignLeafIndicesRec(child, idx))
      idx
    }
  }

  /**
   * Builds the projection of a single input that outputs one column per leaf under `cols`, in the
   * order of `cols`. Assigns the leaf positions of `cols`, starting at 0.
   */
  private def buildProject(
      cols: JList[NestedColumn],
      inputRowType: RelDataType,
      rexBuilder: RexBuilder): JList[RexNode] = {
    val cnt = assignLeafIndices(cols, startIndex = 0)
    buildSideProjects(cols, inputRowType, indexShift = 0, cnt, rexBuilder)
  }

  /**
   * Builds one `RexNode` per leaf under the given top-level columns, as field-access chains rooted
   * at an input ref into the side's own input row. Both the ref index and its declared type come
   * from `sideRowType` (the side's non-widened join INPUT row type) at the rebased position
   * `col.indexInOriginSchema + indexShift`. The result is ordered by `indexOfLeafInNewSchema`
   * ascending, as a contiguous block of size `expectedCount`.
   */
  private def buildSideProjects(
      cols: JList[NestedColumn],
      sideRowType: RelDataType,
      indexShift: Int,
      expectedCount: Int,
      rexBuilder: RexBuilder): JList[RexNode] = {
    val slots = new Array[RexNode](expectedCount)
    if (expectedCount == 0) {
      return java.util.Arrays.asList(slots: _*)
    }
    // The leaf indices are global, so this side's block starts at its smallest index.
    var base = Int.MaxValue
    cols.forEach(c => base = math.min(base, minLeafIndex(c)))
    cols.forEach {
      col =>
        // Right-side columns are indexed in the join row, but the projection reads the input row.
        val rebasedIndex = col.indexInOriginSchema + indexShift
        val rootType = sideRowType.getFieldList.get(rebasedIndex).getType
        val rootRef = rexBuilder.makeInputRef(rootType, rebasedIndex)
        // Place each leaf's access chain at its position in the projection.
        collectLeafAccesses(col, rootRef, rexBuilder).forEach {
          pair => slots(pair._1.indexOfLeafInNewSchema - base) = pair._2
        }
    }
    java.util.Arrays.asList(slots: _*)
  }

  /** Smallest `indexOfLeafInNewSchema` assigned anywhere under `col` (including `col` itself). */
  private def minLeafIndex(col: NestedColumn): Int = {
    if (col.isLeaf || col.children.isEmpty) {
      col.indexOfLeafInNewSchema
    } else {
      var min = Int.MaxValue
      col.children.values().forEach(child => min = math.min(min, minLeafIndex(child)))
      min
    }
  }

  /**
   * Collects, for every leaf under `col` (or `col` itself if it has no children / is a leaf), a
   * pair of the leaf [[NestedColumn]] and the `RexNode` field-access chain rooted at `rootRex` that
   * reaches it.
   */
  private def collectLeafAccesses(
      col: NestedColumn,
      rootRex: RexNode,
      rexBuilder: RexBuilder): JList[(NestedColumn, RexNode)] = {
    val result = new JArrayList[(NestedColumn, RexNode)]()
    collectLeafAccessesInto(col, rootRex, rexBuilder, result)
    result
  }

  private def collectLeafAccessesInto(
      col: NestedColumn,
      rex: RexNode,
      rexBuilder: RexBuilder,
      acc: JList[(NestedColumn, RexNode)]): Unit = {
    if (col.isLeaf || col.children.isEmpty) {
      acc.add((col, rex))
    } else {
      col.children.values().forEach {
        child =>
          // by index: a case-insensitive name lookup can pick the wrong field of ROW<a, A>
          val childRex = rexBuilder.makeFieldAccess(rex, child.indexInOriginSchema)
          collectLeafAccessesInto(child, childRex, rexBuilder, acc)
      }
    }
  }

  /**
   * The types of the columns produced by `sideProjects`. If `nullable` is set, they are made
   * nullable the way a join makes the columns of a null-generating input nullable.
   */
  private def leafTypes(
      sideProjects: JList[RexNode],
      nullable: Boolean,
      typeFactory: RelDataTypeFactory): JList[RelDataType] = {
    sideProjects
      .map(p => if (nullable) typeFactory.createTypeWithNullability(p.getType, true) else p.getType)
      .toList
      .asJava
  }

  /**
   * Returns true if pushing the used leaves below a join or filter removes at least one leaf.
   *
   * This is the case if `projects` and/or `condition` read a ROW column only through field accesses
   * and do not read all of its leaves.
   */
  def hasPrunableNestedLeaf(
      projects: JList[RexNode],
      condition: RexNode,
      rowType: RelDataType): Boolean = {
    val exprs = new JArrayList[RexNode](projects)
    exprs.add(condition)
    build(exprs, rowType).columns.values().exists(isPrunable)
  }

  /**
   * Like [[hasPrunableNestedLeaf]], for the project above a join and the join condition, which read
   * the columns of the left input followed by the columns of the right input.
   */
  def hasPrunableNestedLeaf(
      projects: JList[RexNode],
      condition: RexNode,
      leftRowType: RelDataType,
      rightRowType: RelDataType,
      typeFactory: RelDataTypeFactory): Boolean = {
    hasPrunableNestedLeaf(
      projects,
      condition,
      inputsRowType(leftRowType, rightRowType, typeFactory))
  }

  /**
   * The columns of both join inputs. The field names are unique, like those of a join output,
   * because the columns are identified by name. The fields keep the types of the inputs: the
   * nullability that an outer join adds is applied to the rewritten expressions instead.
   */
  private def inputsRowType(
      leftRowType: RelDataType,
      rightRowType: RelDataType,
      typeFactory: RelDataTypeFactory): RelDataType = {
    SqlValidatorUtil.deriveJoinRowType(
      leftRowType,
      rightRowType,
      JoinRelType.INNER,
      typeFactory,
      null,
      java.util.Collections.emptyList())
  }

  private def isPrunable(col: NestedColumn): Boolean = {
    // A whole-column reference (col.isLeaf) or a reference with no field access at all
    // (no children) has nothing to prune.
    if (col.isLeaf || col.children.isEmpty) {
      false
    } else {
      leafCount(col) < totalLeafCount(col.originFieldType)
    }
  }

  /** Number of leaves referenced under `col` (i.e. in the used-field tree). */
  private def leafCount(col: NestedColumn): Int = {
    if (col.isLeaf || col.children.isEmpty) {
      // a leaf that is a struct is used whole, i.e. with all of its own leaves
      totalLeafCount(col.originFieldType)
    } else {
      col.children.values().map(leafCount).sum
    }
  }

  /** Total number of leaves in `tpe`, recursing into nested ROW types. */
  private def totalLeafCount(tpe: RelDataType): Int = {
    if (tpe.isStruct) {
      tpe.getFieldList.map(f => totalLeafCount(f.getType)).sum
    } else {
      1
    }
  }

  private def traverse(
      parent: NestedColumn,
      index: Int,
      path: JList[Int],
      allPaths: JList[Array[Int]]): Int = {
    val tail = path.size()
    // push self
    path.add(parent.indexInOriginSchema)
    val newIndex = if (parent.isLeaf) {
      // leaf node
      parent.indexOfLeafInNewSchema = index
      // ignore root node
      allPaths.add(path.asScala.toArray)
      index + 1
    } else {
      // iterate children
      parent.children.values().foldLeft(index) {
        case (index, child) =>
          traverse(child, index, path, allPaths)
      }
    }
    // pop self
    path.remove(tail)
    newIndex
  }
}

/**
 * A RexShuttle to rewrite field accesses of RexNode with nested projection.
 *
 * For `RexInputRef`, it uses the old input ref name to find the new input fields ref and use the
 * [[NestedColumn.indexOfLeafInNewSchema]] to generate the new input ref.
 *
 * For `RexFieldAccess`, it will traverse to the top level of the field access and then to generate
 * new RexNode. There are 3 situations we need to consider:
 *   1. if top level field is marked to use all sub-fields , make field access of the reference and
 *      warp the ref as RexFieldAccess with the sub field name; 2. if top level field isn't marked
 *      to use all sub-fields and its direct field is marked as leaf node, make field reference of
 *      the direct subfield; 3. if neither situation above happens, return from the recursion with
 *      the updated parent.
 *
 * When the process is back from the recursion, it still has 2 situations need to consider:
 *   1. if the process has found the reference of the upper level, just make an access on the
 *      reference founded before; 2. if the process hasn't found the first reference, the process
 *      continues to search under the current parent.
 */
private class NestedSchemaRewriter(
    schema: NestedSchema,
    builder: RexBuilder,
    leafTypes: JList[RelDataType])
  extends RexShuttle {

  private def leafRef(column: NestedColumn): RexInputRef = {
    val tpe =
      if (leafTypes == null) column.originFieldType
      else leafTypes.get(column.indexOfLeafInNewSchema)
    new RexInputRef(column.indexOfLeafInNewSchema, tpe)
  }

  override def visitInputRef(inputRef: RexInputRef): RexNode = {
    val name = schema.inputRowType.getFieldNames.get(inputRef.getIndex)
    if (!schema.columns.containsKey(name)) {
      throw new TableException("Illegal input field access" + name)
    } else {
      leafRef(schema.columns.get(name))
    }
  }

  override def visitFieldAccess(fieldAccess: RexFieldAccess): RexNode = {
    val (node, _) = traverse(fieldAccess)
    if (node.isDefined) {
      node.get
    } else {
      throw new TableException("Unknown field " + fieldAccess + " when rewrite projection ")
    }
  }

  private def traverse(fieldAccess: RexFieldAccess): (Option[RexNode], NestedColumn) = {
    fieldAccess.getReferenceExpr match {
      case ref: RexInputRef =>
        val name = schema.inputRowType.getFieldNames.get(ref.getIndex)
        val parent = schema.columns.get(name)
        if (parent.isLeaf) {
          (Some(copyFieldAccess(leafRef(parent), fieldAccess.getField.getName, builder)), parent)
        } else {
          val child = parent.children.get(fieldAccess.getField.getName)
          if (child.isLeaf) {
            (Some(leafRef(child)), child)
          } else {
            (Option.empty, child)
          }
        }
      case acc: RexFieldAccess =>
        val (field, parent) = traverse(acc)
        if (field.isDefined) {
          (Some(copyFieldAccess(field.get, fieldAccess.getField.getName, builder)), parent)
        } else {
          val child = parent.children.get(fieldAccess.getField.getName)
          if (child.isLeaf) {
            (Some(leafRef(child)), child)
          } else {
            (Option.empty, child)
          }
        }
      case expr =>
        // rewrite operands of the expression
        val newExpr = expr.accept(this)
        // rebuild FieldAccess
        (Some(copyFieldAccess(newExpr, fieldAccess.getField.getName, builder)), null)
    }
  }

  // Extra CASTs should be avoided since only need to copy FieldAccess
  private def copyFieldAccess(
      newExpr: RexNode,
      fieldName: String,
      rexBuilder: RexBuilder): RexNode = {
    // rebuild fieldAccess
    val fieldAccess = rexBuilder.makeFieldAccess(newExpr, fieldName, true)
    fieldAccess match {
      case call: RexCall =>
        call.getOperands.get(0)
      case _ =>
        fieldAccess
    }
  }
}

/** An RexVisitor to extract all referenced input fields */
private class NestedSchemaExtractor(schema: NestedSchema) extends RexVisitorImpl[Unit](true) {

  override def visitFieldAccess(fieldAccess: RexFieldAccess): Unit = {
    def internalVisit(fieldAccess: RexFieldAccess): (Boolean, Int, List[String]) = {
      fieldAccess.getReferenceExpr match {
        case ref: RexInputRef =>
          (true, ref.getIndex, List(ref.getName, fieldAccess.getField.getName))
        case fac: RexFieldAccess =>
          val (success, i, n) = internalVisit(fac)
          (success, i, if (success) n :+ fieldAccess.getField.getName else null)
        case expr =>
          // only extract operands of the expression
          expr.accept(this)
          (false, -1, null)
      }
    }

    // extract the info
    val (success, index, names) = internalVisit(fieldAccess)
    if (!success) {
      return
    }

    val topLevelNodeName = schema.inputRowType.getFieldNames.get(index)
    val topLevelNode = if (!schema.columns.contains(topLevelNodeName)) {
      val fieldType = schema.inputRowType.getFieldList.get(index).getType
      val node = new NestedColumn(topLevelNodeName, index, fieldType)
      schema.columns.put(topLevelNodeName, node)
      node
    } else {
      schema.columns.get(topLevelNodeName)
    }

    val leaf = names.slice(1, names.size).foldLeft(topLevelNode) {
      case (parent, name) =>
        if (parent.isLeaf) {
          return
        }
        if (!parent.children.containsKey(name)) {
          val rowtype = parent.originFieldType
          val index = rowtype.getFieldNames.indexOf(name)
          if (index < 0) {
            throw new TableException(
              String.format("Could not find field %s in field %s.", name, parent.originFieldType))
          }
          parent.addChild(new NestedColumn(name, index, rowtype.getFieldList.get(index).getType))
        }
        parent.children.get(name)
    }
    leaf.markLeaf()
  }

  override def visitInputRef(inputRef: RexInputRef): Unit = {
    val name = schema.inputRowType.getFieldNames.get(inputRef.getIndex)
    if (schema.columns.containsKey(name)) {
      // mark the node as top level node
      val leaf = schema.columns.get(name)
      leaf.markLeaf()
    } else {
      val index = inputRef.getIndex
      val fieldType = schema.inputRowType.getFieldList.get(index).getType
      val leaf = new NestedColumn(name, index, fieldType)
      schema.columns.put(leaf.name, leaf)
      leaf.markLeaf()
    }
  }
}
