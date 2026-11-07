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
package org.apache.flink.table.planner.codegen

import org.apache.flink.streaming.api.functions.ProcessFunction
import org.apache.flink.table.api.{TableException, ValidationException}
import org.apache.flink.table.api.config.{ExecutionConfigOptions, OptimizerConfigOptions}
import org.apache.flink.table.api.config.ExecutionConfigOptions
import org.apache.flink.table.data.RowData
import org.apache.flink.table.data.binary.BinaryRowData
import org.apache.flink.table.data.util.DataFormatConverters.{getConverterForDataType, DataFormatConverter}
import org.apache.flink.table.functions.BuiltInFunctionDefinitions
import org.apache.flink.table.legacy.types.logical.TypeInformationRawType
import org.apache.flink.table.planner.calcite.{FlinkTypeFactory, RexDistinctKeyVariable, RexFieldVariable}
import org.apache.flink.table.planner.codegen.CodeGenUtils._
import org.apache.flink.table.planner.codegen.GeneratedExpression.{NEVER_NULL, NO_CODE}
import org.apache.flink.table.planner.codegen.GenerateUtils._
import org.apache.flink.table.planner.codegen.JsonGenerateUtils.{isJsonFunctionOperand, isJsonObjectOperand, isJsonObjectOrArrayOperand}
import org.apache.flink.table.planner.codegen.JsonGenerateUtils.{isJsonFunctionOperand, isSupportedJsonOperand}
import org.apache.flink.table.planner.codegen.calls._
import org.apache.flink.table.planner.codegen.calls.{JsonCallGen, _}
import org.apache.flink.table.planner.codegen.calls.ScalarOperatorGens._
import org.apache.flink.table.planner.codegen.calls.SearchOperatorGen.generateSearch
import org.apache.flink.table.planner.functions.bridging.BridgingSqlFunction
import org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable._
import org.apache.flink.table.planner.functions.sql.SqlThrowExceptionFunction
import org.apache.flink.table.planner.functions.utils.{ScalarSqlFunction, TableSqlFunction}
import org.apache.flink.table.planner.plan.utils.{FlinkRexUtil, RexLiteralUtil}
import org.apache.flink.table.planner.utils.ShortcutUtils
import org.apache.flink.table.runtime.types.LogicalTypeDataTypeConverter.fromLogicalTypeToDataType
import org.apache.flink.table.runtime.types.PlannerTypeUtils.isInteroperable
import org.apache.flink.table.runtime.typeutils.TypeCheckUtils
import org.apache.flink.table.runtime.typeutils.TypeCheckUtils.{isNumeric, isTemporal, isTimeInterval}
import org.apache.flink.table.types.logical._
import org.apache.flink.table.typeutils.TimeIndicatorTypeInfo

import org.apache.calcite.rex._
import org.apache.calcite.sql.`type`.{ReturnTypes, SqlTypeName}
import org.apache.calcite.sql.{SqlKind, SqlOperator}
import org.slf4j.LoggerFactory

import scala.collection.JavaConversions._
import scala.collection.mutable

/**
 * This code generator is mainly responsible for generating codes for a given calcite [[RexNode]].
 * It can also generate type conversion codes for the result converter.
 */
class ExprCodeGenerator(
    ctx: CodeGeneratorContext,
    nullableInput: Boolean,
    val rexProgram: RexProgram)
  extends RexVisitor[GeneratedExpression] {

  def this(ctx: CodeGeneratorContext, nullableInput: Boolean) =
    this(ctx, nullableInput, null)

  /** term of the [[ProcessFunction]]'s context, can be changed when needed */
  var contextTerm = "ctx"

  /** information of the first input */
  var input1Type: LogicalType = _
  var input1Term: String = _
  var input1FieldMapping: Option[Array[Int]] = None

  /** information of the optional second input */
  var input2Type: Option[LogicalType] = None
  var input2Term: Option[String] = None
  var input2FieldMapping: Option[Array[Int]] = None

  /** information of the user-defined constructor */
  var functionContextTerm: Option[String] = None

  /** Bind the input information, should be called before generating expression. */
  def bindInput(
      inputType: LogicalType,
      inputTerm: String = DEFAULT_INPUT1_TERM,
      inputFieldMapping: Option[Array[Int]] = None): ExprCodeGenerator = {
    input1Type = inputType
    input1Term = inputTerm
    input1FieldMapping = inputFieldMapping
    this
  }

  /**
   * In some cases, the expression will have two inputs (e.g. join condition and udtf). We should
   * bind second input information before use.
   */
  def bindSecondInput(
      inputType: LogicalType,
      inputTerm: String = DEFAULT_INPUT2_TERM,
      inputFieldMapping: Option[Array[Int]] = None): ExprCodeGenerator = {
    input2Type = Some(inputType)
    input2Term = Some(inputTerm)
    input2FieldMapping = inputFieldMapping
    this
  }

  /**
   * In some cases, we should use user-defined input for constructor. For example,
   * ScalaFunctionCodeGen allows to use user-defined context term rather than get from invoking
   * getRuntimeContext() method.
   */
  def bindConstructorTerm(inputFunctionContextTerm: String): ExprCodeGenerator = {
    functionContextTerm = Some(inputFunctionContextTerm)
    this
  }

  private lazy val input1Mapping: Array[Int] = input1FieldMapping match {
    case Some(mapping) => mapping
    case _ => fieldIndices(input1Type)
  }

  private lazy val input2Mapping: Array[Int] = input2FieldMapping match {
    case Some(mapping) => mapping
    case _ =>
      input2Type match {
        case Some(input) => fieldIndices(input)
        case _ => Array[Int]()
      }
  }

  /**
   * Local refs used in several places that may not run, e.g. two CASE branches. Each gets one
   * method that computes it at most once per record.
   */
  private lazy val memoizedLocalRefs: Set[Int] = {
    if (rexProgram == null || input1Type == null) {
      Set.empty
    } else {
      val exprs = rexProgram.getExprList
      val sites = mutable.Map[Int, Int]().withDefaultValue(0)
      val inRepeatedBranch = mutable.Set[Int]()
      exprs.zipWithIndex.foreach {
        case (call: RexCall, k) =>
          val always = alwaysEvaluatedRefs(call)
          conditionalOperandIndices(call).foreach {
            i =>
              val guarded = alwaysEvaluatedRefs(call.getOperands.get(i)) -- always
              guarded.foreach(idx => sites(idx) += 1)
              // a call emitted at several uses repeats its branches too
              if (emittedSeveralTimes(k)) inRepeatedBranch ++= guarded
          }
        case _ =>
      }
      val usedInSeveralBranches =
        (sites.collect { case (idx, count) if count > 1 => idx } ++ inRepeatedBranch).toSet
          .filterNot(rootAlwaysEvaluatedRefs)
      // needed by the projection, but by the filter only in a branch: the projection reuses what
      // the filter computed instead of computing it again
      val filterBranchAndProjection =
        (conditionReferencedRefs -- conditionAlwaysEvaluatedRefs).intersect(
          projectionReferencedRefs)
      usedInSeveralBranches ++ filterBranchAndProjection
    }
  }

  /**
   * Local refs that the filter evaluates for every record, or the projection for every record it
   * keeps. Unless memoized, they stay inline; a memoized method that needs one reads it from
   * members.
   */
  private lazy val rootAlwaysEvaluatedRefs: Set[Int] = roots.flatMap(alwaysEvaluatedRefs).toSet

  /** Decides which PARSE_JSON calls parse with a reader, see [[SelectiveParseJsonCodeGen]]. */
  private lazy val selectiveParseJson: SelectiveParseJsonCodeGen =
    if (rexProgram == null || input1Type == null) null
    else new SelectiveParseJsonCodeGen(ctx, rexProgram)

  /** The reader term for a PARSE_JSON call, or null for the full parse. */
  private def parseJsonReader(call: RexCall): String =
    if (selectiveParseJson == null) null else selectiveParseJson.readerOf(call)

  /** Decides which JSON function inputs use a reader, see [[SelectiveJsonFunctionCodeGen]]. */
  private lazy val selectiveJsonFunctions: SelectiveJsonFunctionCodeGen =
    if (rexProgram == null || input1Type == null) null
    else new SelectiveJsonFunctionCodeGen(ctx, rexProgram)

  /** The reader term for the input of a JSON function call, or null for the full parse. */
  private def jsonFunctionReader(call: RexCall): String =
    if (selectiveJsonFunctions == null) null else selectiveJsonFunctions.readerOf(call)

  /** The projection columns and the filter. */
  private lazy val roots: Seq[RexNode] =
    rexProgram.getProjectList.toSeq ++ Option(rexProgram.getCondition).toSeq

  /** Non-shareable calls whose code is emitted more than once: generated anew at each use. */
  private lazy val emittedSeveralTimes: Set[Int] = {
    def emittedAtEachUse(expr: RexNode) = expr.isInstanceOf[RexCall] && !isShareable(expr)
    val exprs = rexProgram.getExprList
    val count = mutable.Map[Int, Int]().withDefaultValue(0)
    def use(node: RexNode, times: Int): Unit = node match {
      case ref: RexLocalRef => count(ref.getIndex) += times
      case call: RexCall => call.getOperands.foreach(use(_, times))
      case access: RexFieldAccess => use(access.getReferenceExpr, times)
      case _ =>
    }
    roots.foreach(use(_, 1))
    (exprs.size - 1 to localRefInputArity by -1).foreach {
      k => use(exprs.get(k), if (emittedAtEachUse(exprs.get(k))) count(k) else 1)
    }
    count.collect { case (k, c) if c > 1 && emittedAtEachUse(exprs.get(k)) => k }.toSet
  }

  /** Local refs every record evaluates in the filter; empty without a filter. */
  private lazy val conditionAlwaysEvaluatedRefs: Set[Int] =
    Option(rexProgram.getCondition).map(alwaysEvaluatedRefs).getOrElse(Set.empty)

  /** Local refs used anywhere in the filter; empty without a filter. */
  private lazy val conditionReferencedRefs: Set[Int] =
    Option(rexProgram.getCondition).map(referencedRefs).getOrElse(Set.empty)

  /** Local refs used anywhere in the projection. */
  private lazy val projectionReferencedRefs: Set[Int] =
    rexProgram.getProjectList.flatMap(referencedRefs).toSet

  private val alwaysEvaluatedRefsCache = mutable.Map[Int, Set[Int]]()

  private val referencedRefsCache = mutable.Map[Int, Set[Int]]()

  // index -> name of the memo method
  private val memoizedRefs = mutable.Map[Int, String]()

  /** Local refs computed inline whose result memo methods read from members. */
  private lazy val sharedRefs: Set[Int] = memoizedLocalRefs.flatMap(memoInlineRefs)

  /** Input fields memo methods use: read once by the calling code and shared through members. */
  private lazy val memoInputFields: Set[Int] = memoizedLocalRefs.flatMap(inputFieldsOf)

  private val sharedInputFields = mutable.Set[Int]()

  private val inputFieldsCache = mutable.Map[Int, Set[Int]]()

  private val memberTerms = mutable.Map[Int, GeneratedExpression]()

  // set while generating without pre-generation, memo methods or shared local refs
  private var plain = false

  /**
   * Generates without pre-generation, memo methods or shared local refs; input fields may still be
   * read from their members. For code that runs for only some of the columns, e.g. the key-only
   * projection of partial deletes.
   */
  def generatePlainExpression(rex: RexNode): GeneratedExpression = {
    val saved = plain
    plain = true
    try {
      rex.accept(this)
    } finally {
      plain = saved
    }
  }

  /**
   * Generates an expression from a RexNode. If objects or variables can be reused, they will be
   * added to reusable code sections internally.
   *
   * @param rex
   *   Calcite row expression
   * @return
   *   instance of GeneratedExpression
   */
  def generateExpression(rex: RexNode): GeneratedExpression = {
    // only for the filter and the projection columns, not for nested nodes
    val isCondition = rexProgram != null && (rex eq rexProgram.getCondition)
    val isProjection = rexProgram != null && rexProgram.getProjectList.exists(_ eq rex)
    if (input1Type != null && !plain && (isCondition || isProjection)) {
      val always = if (isCondition) conditionAlwaysEvaluatedRefs else rootAlwaysEvaluatedRefs
      // refs this expression uses that are computed for every record anyway: generate them first,
      // so a branch that needs one reuses it instead of computing its own copy
      referencedRefs(rex)
        .intersect(always)
        .toSeq
        .sorted
        .foreach(i => visitLocalRef(new RexLocalRef(i, rexProgram.getExprList.get(i).getType)))
    }
    rex.accept(this)
  }

  /**
   * Generates an expression that converts the first input (and second input) into the given type.
   * If two inputs are converted, the second input is appended. If objects or variables can be
   * reused, they will be added to reusable code sections internally. The evaluation result will be
   * stored in the variable outRecordTerm.
   *
   * @param returnType
   *   conversion target type. Inputs and output must have the same arity.
   * @param outRecordTerm
   *   the result term
   * @param outRecordWriterTerm
   *   the result writer term
   * @param reusedOutRow
   *   If objects or variables can be reused, they will be added to reusable code sections
   *   internally.
   * @return
   *   instance of GeneratedExpression
   */
  def generateConverterResultExpression(
      returnType: RowType,
      returnTypeClazz: Class[_ <: RowData],
      outRecordTerm: String = DEFAULT_OUT_RECORD_TERM,
      outRecordWriterTerm: String = DEFAULT_OUT_RECORD_WRITER_TERM,
      reusedOutRow: Boolean = true,
      fieldCopy: Boolean = false,
      rowtimeExpression: Option[RexNode] = None): GeneratedExpression = {
    val input1AccessExprs = input1Mapping.map {
      case TimeIndicatorTypeInfo.ROWTIME_STREAM_MARKER | TimeIndicatorTypeInfo.ROWTIME_BATCH_MARKER
          if rowtimeExpression.isDefined =>
        // generate rowtime attribute from expression
        generateExpression(rowtimeExpression.get)
      case TimeIndicatorTypeInfo.ROWTIME_STREAM_MARKER |
          TimeIndicatorTypeInfo.ROWTIME_BATCH_MARKER =>
        throw new TableException("Rowtime extraction expression missing. Please report a bug.")
      case TimeIndicatorTypeInfo.PROCTIME_STREAM_MARKER =>
        // attribute is proctime indicator.
        // we use a null literal and generate a timestamp when we need it.
        generateNullLiteral(new LocalZonedTimestampType(true, TimestampKind.PROCTIME, 3))
      case TimeIndicatorTypeInfo.PROCTIME_BATCH_MARKER =>
        // attribute is proctime field in a batch query.
        // it is initialized with the current time.
        generateCurrentTimestamp(ctx)
      case idx =>
        // get type of result field
        generateInputAccess(ctx, input1Type, input1Term, idx, nullableInput, fieldCopy)
    }

    val input2AccessExprs = input2Type match {
      case Some(ti) =>
        input2Mapping
          .map(idx => generateInputAccess(ctx, ti, input2Term.get, idx, nullableInput, true))
          .toSeq
      case None => Seq() // add nothing
    }

    generateResultExpression(
      input1AccessExprs ++ input2AccessExprs,
      returnType,
      returnTypeClazz,
      outRow = outRecordTerm,
      outRowWriter = Some(outRecordWriterTerm),
      reusedOutRow = reusedOutRow)
  }

  /**
   * Generates an expression from a sequence of other expressions. The evaluation result may be
   * stored in the variable outRecordTerm.
   *
   * @param fieldExprs
   *   field expressions to be converted
   * @param returnType
   *   conversion target type. Type must have the same arity than fieldExprs.
   * @param outRow
   *   the result term
   * @param outRowWriter
   *   the result writer term for BinaryRowData.
   * @param reusedOutRow
   *   If objects or variables can be reused, they will be added to reusable code sections
   *   internally.
   * @param outRowAlreadyExists
   *   Don't need addReusableRecord if out row already exists.
   * @return
   *   instance of GeneratedExpression
   */
  def generateResultExpression(
      fieldExprs: Seq[GeneratedExpression],
      returnType: RowType,
      returnTypeClazz: Class[_ <: RowData],
      outRow: String = DEFAULT_OUT_RECORD_TERM,
      outRowWriter: Option[String] = Some(DEFAULT_OUT_RECORD_WRITER_TERM),
      reusedOutRow: Boolean = true,
      outRowAlreadyExists: Boolean = false): GeneratedExpression = {
    val fieldExprIdxToOutputRowPosMap = fieldExprs.indices.map(i => i -> i).toMap
    generateResultExpression(
      fieldExprs,
      fieldExprIdxToOutputRowPosMap,
      returnType,
      returnTypeClazz,
      outRow,
      outRowWriter,
      reusedOutRow,
      outRowAlreadyExists)
  }

  /**
   * Generates an expression from a sequence of other expressions. The evaluation result may be
   * stored in the variable outRecordTerm.
   *
   * @param fieldExprs
   *   field expressions to be converted
   * @param fieldExprIdxToOutputRowPosMap
   *   Mapping index of fieldExpr in `fieldExprs` to position of output row.
   * @param returnType
   *   conversion target type. Type must have the same arity than fieldExprs.
   * @param outRow
   *   the result term
   * @param outRowWriter
   *   the result writer term for BinaryRowData.
   * @param reusedOutRow
   *   If objects or variables can be reused, they will be added to reusable code sections
   *   internally.
   * @param outRowAlreadyExists
   *   Don't need addReusableRecord if out row already exists.
   * @return
   *   instance of GeneratedExpression
   */
  def generateResultExpression(
      fieldExprs: Seq[GeneratedExpression],
      fieldExprIdxToOutputRowPosMap: Map[Int, Int],
      returnType: RowType,
      returnTypeClazz: Class[_ <: RowData],
      outRow: String,
      outRowWriter: Option[String],
      reusedOutRow: Boolean,
      outRowAlreadyExists: Boolean): GeneratedExpression = {
    // initial type check
    if (returnType.getFieldCount != fieldExprs.length) {
      throw new CodeGenException(
        s"Arity [${returnType.getFieldCount}] of result type [$returnType] does not match " +
          s"number [${fieldExprs.length}] of expressions [$fieldExprs].")
    }
    if (fieldExprIdxToOutputRowPosMap.size != fieldExprs.length) {
      throw new CodeGenException(
        s"Size [${returnType.getFieldCount}] of fieldExprIdxToOutputRowPosMap does not match " +
          s"number [${fieldExprs.length}] of expressions [$fieldExprs].")
    }
    // type check
    fieldExprs.zipWithIndex.foreach {
      // timestamp type(Include TimeIndicator) and generic type can compatible with each other.
      case (fieldExpr, i)
          if fieldExpr.resultType.isInstanceOf[TypeInformationRawType[_]] ||
            fieldExpr.resultType.isInstanceOf[TimestampType] =>
        if (
          returnType.getTypeAt(i).getClass != fieldExpr.resultType.getClass
          && !returnType.getTypeAt(i).isInstanceOf[TypeInformationRawType[_]]
        ) {
          throw new CodeGenException(
            s"Incompatible types of expression and result type, Expression[$fieldExpr] type is " +
              s"[${fieldExpr.resultType}], result type is [${returnType.getTypeAt(i)}]")
        }
      case (fieldExpr, i) if !isInteroperable(fieldExpr.resultType, returnType.getTypeAt(i)) =>
        throw new CodeGenException(
          s"Incompatible types of expression and result type. Expression[$fieldExpr] type is " +
            s"[${fieldExpr.resultType}], result type is [${returnType.getTypeAt(i)}]")
      case _ => // ok
    }

    val setFieldsCode = fieldExprs.zipWithIndex
      .map {
        case (fieldExpr, index) =>
          val pos = fieldExprIdxToOutputRowPosMap.getOrElse(
            index,
            throw new CodeGenException(s"Illegal field expr index: $index"))
          rowSetField(ctx, returnTypeClazz, outRow, pos.toString, fieldExpr, outRowWriter)
      }
      .mkString("\n")

    val outRowInitCode = if (!outRowAlreadyExists) {
      val initCode = generateRecordStatement(returnType, returnTypeClazz, outRow, outRowWriter, ctx)
      if (reusedOutRow) {
        NO_CODE
      } else {
        initCode
      }
    } else {
      NO_CODE
    }

    val code = if (returnTypeClazz == classOf[BinaryRowData] && outRowWriter.isDefined) {
      val writer = outRowWriter.get
      val resetWriter = s"$writer.reset();"
      val completeWriter: String = s"$writer.complete();"
      s"""
         |$outRowInitCode
         |$resetWriter
         |$setFieldsCode
         |$completeWriter
        """.stripMargin
    } else {
      s"""
         |$outRowInitCode
         |$setFieldsCode
        """.stripMargin
    }
    GeneratedExpression(outRow, NEVER_NULL, code, returnType)
  }

  override def visitInputRef(inputRef: RexInputRef): GeneratedExpression = {
    if (input1Type == null) {
      return GeneratedExpression(
        inputRef.getName,
        inputRef.getName + "IsNull",
        NO_CODE,
        FlinkTypeFactory.toLogicalType(inputRef.getType))
    }
    // for the general cases with a previous call to bindInput()
    val input1Arity = localRefInputArity
    // if inputRef index is within size of input1 we work with input1, input2 otherwise
    val input = if (inputRef.getIndex < input1Arity) {
      (input1Type, input1Term)
    } else {
      (
        input2Type.getOrElse(throw new CodeGenException("Invalid input access.")),
        input2Term.getOrElse(throw new CodeGenException("Invalid input access.")))
    }

    val index = if (input._2 == input1Term) {
      inputRef.getIndex
    } else {
      inputRef.getIndex - input1Arity
    }

    generateInputAccess(ctx, input._1, input._2, index, nullableInput, true)
  }

  override def visitTableInputRef(rexTableInputRef: RexTableInputRef): GeneratedExpression =
    visitInputRef(rexTableInputRef)

  override def visitFieldAccess(rexFieldAccess: RexFieldAccess): GeneratedExpression = {
    val refExpr = rexFieldAccess.getReferenceExpr.accept(this)
    val index = rexFieldAccess.getField.getIndex
    val fieldAccessExpr = generateFieldAccess(ctx, refExpr.resultType, refExpr.resultTerm, index)

    // Use the field access' own (planner-derived) type: a field of a nullable parent row is nullable even if declared NOT NULL.
    val resultType = FlinkTypeFactory.toLogicalType(rexFieldAccess.getType)

    val resultTypeTerm = primitiveTypeTermForType(resultType)
    val defaultValue = primitiveDefaultValue(resultType)
    val Seq(resultTerm, nullTerm) =
      ctx.addReusableLocalVariables((resultTypeTerm, "result"), ("boolean", "isNull"))

    val resultCode =
      s"""
         |${refExpr.code}
         |if (${refExpr.nullTerm}) {
         |  $resultTerm = $defaultValue;
         |  $nullTerm = true;
         |}
         |else {
         |  ${fieldAccessExpr.code}
         |  $resultTerm = ${fieldAccessExpr.resultTerm};
         |  $nullTerm = ${fieldAccessExpr.nullTerm};
         |}
         |""".stripMargin

    GeneratedExpression(resultTerm, nullTerm, resultCode, resultType)
  }

  override def visitLiteral(literal: RexLiteral): GeneratedExpression = {
    val res = RexLiteralUtil.toFlinkInternalValue(literal)
    generateLiteral(ctx, res.f0, res.f1)
  }

  override def visitCorrelVariable(correlVariable: RexCorrelVariable): GeneratedExpression = {
    GeneratedExpression(input1Term, NEVER_NULL, NO_CODE, input1Type)
  }

  override def visitLocalRef(localRef: RexLocalRef): GeneratedExpression = {
    // addReusableLocalVariable
    // for specific custom code generation
    if (input1Type == null) {
      return GeneratedExpression(
        localRef.getName,
        localRef.getName + "IsNull",
        NO_CODE,
        FlinkTypeFactory.toLogicalType(localRef.getType))
    }
    // for the general cases with a previous call to bindInput()
    if (localRef.getIndex >= localRefInputArity) {
      if (rexProgram == null) {
        throw new CodeGenException(s"RexLocalRef(${localRef.getIndex}) requires a RexProgram.")
      }
      val idx = localRef.getIndex
      val target = rexProgram.getExprList.get(idx)
      if (!isDeterministicThroughProgram(target)) {
        return target.accept(this)
      }
      val full = ctx.getReusableLocalRefExpr(idx) match {
        case Some(cached) => cached
        case None =>
          val expr =
            if (plain) target.accept(this)
            else if (memoizedLocalRefs.contains(idx)) memoizedCall(idx, target)
            else if (sharedRefs.contains(idx)) toSharedTerms(idx, target.accept(this))
            else target.accept(this)
          ctx.addReusableLocalRefExpr(idx, expr)
          expr
      }
      return GeneratedExpression(
        full.resultTerm,
        full.nullTerm,
        NO_CODE,
        full.resultType,
        full.literalValue)
    }

    if (memoInputFields.contains(localRef.getIndex)) {
      // a no-op in a memo method: the caller shared all the fields the method reads
      shareInputField(localRef.getIndex)
      return memberTermsOf(localRef.getIndex)
    }

    generateInputAccess(ctx, input1Type, input1Term, localRef.getIndex, nullableInput)
  }

  /** Input fields the memoized local ref reads, directly or through the refs it uses. */
  private def inputFieldsOf(idx: Int): Set[Int] = {
    def walk(node: RexNode): Set[Int] = node match {
      case ref: RexLocalRef if ref.getIndex < localRefInputArity => Set(ref.getIndex)
      case ref: RexLocalRef =>
        inputFieldsCache.getOrElseUpdate(
          ref.getIndex,
          walk(rexProgram.getExprList.get(ref.getIndex)))
      case call: RexCall => call.getOperands.flatMap(walk).toSet
      case access: RexFieldAccess => walk(access.getReferenceExpr)
      case _ => Set.empty
    }
    walk(rexProgram.getExprList.get(idx))
  }

  /** Lets the read of an input field, emitted once per record, also fill the field's members. */
  private def shareInputField(idx: Int): Unit = {
    if (sharedInputFields.add(idx)) {
      val field =
        generateInputAccess(ctx, input1Type, input1Term, idx, nullableInput)
      val member = memberTermsOf(idx)
      val read = ctx.getReusableInputUnboxingExprs(input1Term, idx).get
      read.code = s"""
                     |${read.code}
                     |${member.resultTerm} = ${field.resultTerm};
                     |${member.nullTerm} = ${field.nullTerm};
                     |""".stripMargin
    }
  }

  def visitRexFieldVariable(variable: RexFieldVariable): GeneratedExpression = {
    val internalType = FlinkTypeFactory.toLogicalType(variable.dataType)
    val nullTerm = variable.fieldTerm + "IsNull" // not use newName, keep isNull unique.
    ctx.addReusableMember(s"${primitiveTypeTermForType(internalType)} ${variable.fieldTerm};")
    ctx.addReusableMember(s"boolean $nullTerm;")
    GeneratedExpression(variable.fieldTerm, nullTerm, NO_CODE, internalType)
  }

  def visitDistinctKeyVariable(value: RexDistinctKeyVariable): GeneratedExpression = {
    val inputExpr = ctx.getReusableInputUnboxingExprs(input1Term, 0) match {
      case Some(expr) => expr
      case None =>
        val pType = primitiveTypeTermForType(value.internalType)
        val defaultValue = primitiveDefaultValue(value.internalType)
        val resultTerm = newName(ctx, "field")
        val nullTerm = newName(ctx, "isNull")
        val code =
          s"""
             |$pType $resultTerm = $defaultValue;
             |boolean $nullTerm = true;
             |if ($input1Term != null) {
             |  $nullTerm = false;
             |  $resultTerm = ($pType) $input1Term;
             |}
            """.stripMargin
        val expr = GeneratedExpression(resultTerm, nullTerm, code, value.internalType)
        ctx.addReusableInputUnboxingExprs(input1Term, 0, expr)
        expr
    }
    // hide the generated code as it will be executed only once
    GeneratedExpression(inputExpr.resultTerm, inputExpr.nullTerm, NO_CODE, inputExpr.resultType)
  }

  override def visitRangeRef(rangeRef: RexRangeRef): GeneratedExpression =
    throw new CodeGenException("Range references are not supported yet.")

  override def visitDynamicParam(dynamicParam: RexDynamicParam): GeneratedExpression =
    throw new CodeGenException("Dynamic parameter references are not supported yet.")

  override def visitCall(call: RexCall): GeneratedExpression = {
    val resultType = FlinkTypeFactory.toLogicalType(call.getType)

    // throw exception if json function is called outside JSON_OBJECT or JSON_ARRAY function
    if (isJsonFunctionOperand(call, CodeGenUtils.getExprsFromProgramOrNull(rexProgram))) {
      throw new ValidationException(
        "The JSON() function is currently only supported inside JSON_ARRAY() or as the VALUE param" +
          " of JSON_OBJECT(). Example: JSON_OBJECT('a', JSON('{\"key\": \"value\"}')) or " +
          "JSON_ARRAY(JSON('{\"key\": \"value\"}')).")
    }

    if (call.getKind == SqlKind.SEARCH) {
      return generateSearch(ctx, call.getOperands.get(0).accept(this), rexProgram, call.getOperands)
    }

    // convert operands and help giving untyped NULL literals a type
    val condIdxs = conditionalOperandIndices(call)
    val operands = call.getOperands.zipWithIndex.map {

      // this helps e.g. for AS(null)
      // we might need to extend this logic in case some rules do not create typed NULLs
      case (operandLiteral: RexLiteral, 0)
          if operandLiteral.getType.getSqlTypeName == SqlTypeName.NULL &&
            call.getOperator.getReturnTypeInference == ReturnTypes.ARG0 =>
        generateNullLiteral(resultType)

      // We only support the JSON function inside of JSON_OBJECT or JSON_ARRAY
      case (operand: RexNode, i)
          if isSupportedJsonOperand(
            operand,
            call,
            i,
            CodeGenUtils.getExprsFromProgramOrNull(rexProgram)) =>
        generateJsonCall(operand)

      case (o @ _, i) if condIdxs.contains(i) => visitOperandInScopedCache(o)

      case (o @ _, _) => o.accept(this)
    }

    generateCallExpression(ctx, call, operands, resultType)
  }

  /**
   * Indices of `call`'s operands that are NOT unconditionally evaluated at runtime. Used to scope
   * the RexLocalRef cache so that bodies cached while visiting these operands are not hoisted out
   * of the surrounding short-circuit / if-block.
   *
   *   - `CASE(when_1, then_1, when_2, then_2, ..., else)`: only `when_1` is unconditional.
   *   - `AND(a_0, a_1, ..., a_n)` / `OR(...)`: only `a_0` is unconditional; subsequent operands are
   *     short-circuited by the operator semantics and the codegen.
   *   - `IF(cond, then, else)`: only `cond` is unconditional; `IfCallGen` guards `then`/`else`.
   *   - `COALESCE(v_0, ..., v_n)` / `IFNULL(input, null_replacement)`: only `v_0` / `input` is
   *     unconditional; `generateCoalesce` guards the rest.
   *   - `GREATEST(v_0, ..., v_n)` / `LEAST(...)`: only `v_0` is unconditional;
   *     `generateGreatestLeast` skips the remaining operands once an earlier one is NULL.
   */
  private def conditionalOperandIndices(call: RexCall): Set[Int] = call.getKind match {
    case SqlKind.CASE | SqlKind.AND | SqlKind.OR | SqlKind.COALESCE =>
      (1 until call.getOperands.size).toSet
    case SqlKind.OTHER_FUNCTION
        if call.getOperator == IF || isShortCircuitFunction(call.getOperator) =>
      (1 until call.getOperands.size).toSet
    case _ => Set.empty
  }

  /** Indices of the local refs to shareable calls evaluated on every execution path of `node`. */
  private def alwaysEvaluatedRefs(node: RexNode): Set[Int] = node match {
    case ref: RexLocalRef if ref.getIndex >= localRefInputArity =>
      alwaysEvaluatedRefsCache.getOrElseUpdate(
        ref.getIndex, {
          val expr = rexProgram.getExprList.get(ref.getIndex)
          if (isShareable(expr)) alwaysEvaluatedRefs(expr) + ref.getIndex
          else alwaysEvaluatedRefs(expr)
        }
      )
    case access: RexFieldAccess => alwaysEvaluatedRefs(access.getReferenceExpr)
    case call: RexCall if call.getKind == SqlKind.CASE || call.getOperator == IF =>
      // when_i + (then_i intersect rest), from ELSE backwards; no recursion for large CASEs
      val ops = call.getOperands.toIndexedSeq
      ops.init.grouped(2).toVector.foldRight(alwaysEvaluatedRefs(ops.last)) {
        case (Seq(when, thenValue), rest) =>
          alwaysEvaluatedRefs(when) ++ alwaysEvaluatedRefs(thenValue).intersect(rest)
      }
    case call: RexCall =>
      // guarded operands may be skipped
      val guarded = conditionalOperandIndices(call)
      call.getOperands.zipWithIndex
        .collect { case (operand, i) if !guarded(i) => alwaysEvaluatedRefs(operand) }
        .flatten
        .toSet
    case _ => Set.empty
  }

  /** Indices of the local refs to shareable calls used anywhere in `node`. */
  private def referencedRefs(node: RexNode): Set[Int] = node match {
    case ref: RexLocalRef if ref.getIndex >= localRefInputArity =>
      referencedRefsCache.getOrElseUpdate(
        ref.getIndex, {
          val expr = rexProgram.getExprList.get(ref.getIndex)
          if (isShareable(expr)) referencedRefs(expr) + ref.getIndex else referencedRefs(expr)
        }
      )
    case access: RexFieldAccess => referencedRefs(access.getReferenceExpr)
    case call: RexCall => call.getOperands.flatMap(referencedRefs).toSet
    case _ => Set.empty
  }

  /** Whether the ref's result can be shared: JSON(...) is generated only by its parent. */
  private def isShareable(expr: RexNode): Boolean = expr match {
    case call: RexCall => isDeterministicThroughProgram(call) && !isJsonCall(call)
    case _ => false
  }

  /** JSON(...) is generated only by its JSON_OBJECT or JSON_ARRAY, see generateJsonCall. */
  private def isJsonCall(call: RexCall): Boolean =
    JsonGenerateUtils.isOneOfFunctionDefinitions(call, BuiltInFunctionDefinitions.JSON)

  /** Calls the memo method of the local ref, generating the method on first use. */
  private def memoizedCall(idx: Int, target: RexNode): GeneratedExpression = {
    val method = memoizedRefs.getOrElseUpdate(idx, generateMemoizedMethod(idx, target))
    memberTermsOf(idx).copy(code = s"$method();")
  }

  /**
   * Local refs a memo method reads from members instead of computing them again: those the calling
   * code computes inline anyway. A method the filter needs reads only the filter's refs: a ref it
   * uses that only the projection always computes is memoized (filterBranchAndProjection).
   */
  private def memoInlineRefs(idx: Int): Set[Int] =
    referencedRefs(rexProgram.getExprList.get(idx))
      .intersect(rootAlwaysEvaluatedRefs) -- memoizedLocalRefs

  /**
   * Members holding the value of a memoized or shared local ref, or of a shared input field, the
   * same in every method.
   */
  private def memberTermsOf(idx: Int): GeneratedExpression =
    memberTerms.getOrElseUpdate(
      idx, {
        val resultType =
          FlinkTypeFactory.toLogicalType(rexProgram.getExprList.get(idx).getType)
        val Seq(resultTerm, nullTerm) = newNames(ctx, "localRefResult", "localRefIsNull")
        ctx.addReusableMember(s"${primitiveTypeTermForType(resultType)} $resultTerm;")
        ctx.addReusableMember(s"boolean $nullTerm;")
        GeneratedExpression(resultTerm, nullTerm, NO_CODE, resultType)
      }
    )

  /** Stores the result of a shared local ref in its members and continues with the members. */
  private def toSharedTerms(idx: Int, expr: GeneratedExpression): GeneratedExpression = {
    val shared = memberTermsOf(idx)
    shared.copy(code = s"""
                          |${expr.code}
                          |${shared.resultTerm} = ${expr.resultTerm};
                          |${shared.nullTerm} = ${expr.nullTerm};
                          |""".stripMargin)
  }

  /**
   * Generates `void localRef$N()`, which computes the expression into members once per record. The
   * expression is generated in isolation: own local variables and an empty local-ref cache, as the
   * method can't see the variables of the calling method.
   */
  private def generateMemoizedMethod(idx: Int, target: RexNode): String = {
    val result = memberTermsOf(idx)
    val method = newName(ctx, "localRef")
    val doneTerm = newName(ctx, "localRefDone")
    ctx.addReusableMember(s"boolean $doneTerm;")
    ctx.addReusablePerRecordStatement(s"$doneTerm = false;")

    // refs the calling code computes inline anyway are read from their members
    val shared = memoInlineRefs(idx).toSeq.map(i => i -> memberTermsOf(i))

    // read by the calling code; the method reads them from their members
    inputFieldsOf(idx).foreach(shareInputField)

    val (expr, body) = ctx.inSeparateMethod(method) {
      shared.foreach { case (i, expr) => ctx.addReusableLocalRefExpr(i, expr) }
      val expr = target.accept(this)
      val localRefs = ctx.getReusableLocalRefExprBottomScope.values.map(_.code)
      val body = (ctx.reuseLocalVariableCode(method) +: (localRefs.toSeq :+ expr.code))
        .mkString("\n")
      (expr, body)
    }

    ctx.addReusableMember(s"""
                             |private void $method() throws Exception {
                             |  if ($doneTerm) {
                             |    return;
                             |  }
                             |  $body
                             |  ${result.resultTerm} = ${expr.resultTerm};
                             |  ${result.nullTerm} = ${expr.nullTerm};
                             |  $doneTerm = true;
                             |}
                             |""".stripMargin)
    method
  }

  private def localRefInputArity: Int = input1Type match {
    case r: RowType => r.getFieldCount
    case _ => 1
  }

  private def generateItem(
      ctx: CodeGeneratorContext,
      operands: Seq[GeneratedExpression],
      resultType: LogicalType): GeneratedExpression = {
    operands.head.resultType.getTypeRoot match {
      case LogicalTypeRoot.ARRAY =>
        val array = operands.head
        val index = operands(1)
        requireInteger(index)
        generateArrayElementAt(ctx, array, index, resultType)

      case LogicalTypeRoot.MAP =>
        val key = operands(1)
        generateMapGet(ctx, operands.head, key, resultType)

      case LogicalTypeRoot.ROW | LogicalTypeRoot.STRUCTURED_TYPE =>
        generateDot(ctx, operands, resultType)

      case LogicalTypeRoot.VARIANT =>
        val key = operands(1)
        generateVariantGet(ctx, operands.head, key)

      case _ => throw new CodeGenException("Expect an array, a map, a row or a variant.")
    }
  }

  /**
   * Returns the result type of version 1 of ITEM, ELEMENT and DOT, so that restored plans keep
   * their results. It is the type of the accessed element, so a missing element of a NOT NULL type
   * gives the placeholder of generated code for a NULL, such as -1 for INT, instead of NULL.
   * VARIANT access ignores the result type.
   */
  private def elementTypeV1(
      operands: Seq[GeneratedExpression],
      resultType: LogicalType): LogicalType = {
    operands.head.resultType match {
      case array: ArrayType => array.getElementType
      case map: MapType => map.getValueType
      case row: RowType => row.getTypeAt(row.getFieldIndex(operands(1).literalValue.get.toString))
      case _ => resultType
    }
  }

  private def isShortCircuitFunction(operator: SqlOperator): Boolean = operator match {
    case bsf: BridgingSqlFunction =>
      Set(
        BuiltInFunctionDefinitions.COALESCE,
        BuiltInFunctionDefinitions.IF_NULL,
        BuiltInFunctionDefinitions.GREATEST,
        BuiltInFunctionDefinitions.LEAST).contains(bsf.getDefinition)
    case _ => false
  }

  private def visitOperandInScopedCache(operand: RexNode): GeneratedExpression = {
    ctx.pushLocalRefScope()
    if (rexProgram != null && input1Type != null && !plain) {
      // refs the operand needs on every path: generate them first, so all uses inside it reuse them
      alwaysEvaluatedRefs(operand).toSeq.sorted
        .foreach(i => visitLocalRef(new RexLocalRef(i, rexProgram.getExprList.get(i).getType)))
    }
    val (operandExpr, scopedBodies) = {
      val expr = operand.accept(this)
      val popped = ctx.popLocalRefScope()
      (expr, popped.values.map(_.code).mkString("\n"))
    }
    if (scopedBodies.isEmpty) {
      operandExpr
    } else
      GeneratedExpression(
        operandExpr.resultTerm,
        operandExpr.nullTerm,
        scopedBodies + "\n" + operandExpr.code,
        operandExpr.resultType,
        operandExpr.literalValue)
  }

  override def visitOver(over: RexOver): GeneratedExpression =
    throw new CodeGenException("Aggregate functions over windows are not supported yet.")

  override def visitSubQuery(subQuery: RexSubQuery): GeneratedExpression =
    throw new CodeGenException("Subqueries are not supported yet.")

  override def visitPatternFieldRef(fieldRef: RexPatternFieldRef): GeneratedExpression =
    throw new CodeGenException("Pattern field references are not supported yet.")

  override def visitLambda(var1: RexLambda): GeneratedExpression = {
    throw new CodeGenException("Lambdas are not supported yet.")
  }

  override def visitLambdaRef(var1: RexLambdaRef): GeneratedExpression = {
    throw new CodeGenException("Lambda references are not supported yet.")
  }

  // ----------------------------------------------------------------------------------------

  private def generateCallExpression(
      ctx: CodeGeneratorContext,
      call: RexCall,
      operands: Seq[GeneratedExpression],
      resultType: LogicalType): GeneratedExpression = {
    call.getOperator match {
      // arithmetic
      case PLUS if isNumeric(resultType) =>
        val left = operands.head
        val right = operands(1)
        requireNumeric(left)
        requireNumeric(right)
        generateBinaryArithmeticOperator(ctx, "+", resultType, left, right)

      case PLUS | DATETIME_PLUS if isTemporal(resultType) =>
        val left = operands.head
        val right = operands(1)
        requireTemporal(left)
        requireTemporal(right)
        generateTemporalPlusMinus(ctx, plus = true, resultType, left, right)

      case MINUS if isNumeric(resultType) =>
        val left = operands.head
        val right = operands(1)
        requireNumeric(left)
        requireNumeric(right)
        generateBinaryArithmeticOperator(ctx, "-", resultType, left, right)

      case MINUS | MINUS_DATE if isTemporal(resultType) =>
        val left = operands.head
        val right = operands(1)
        requireTemporal(left)
        requireTemporal(right)
        generateTemporalPlusMinus(ctx, plus = false, resultType, left, right)

      case MULTIPLY if isNumeric(resultType) =>
        val left = operands.head
        val right = operands(1)
        requireNumeric(left)
        requireNumeric(right)
        generateBinaryArithmeticOperator(ctx, "*", resultType, left, right)

      case MULTIPLY if isTimeInterval(resultType) =>
        val left = operands.head
        val right = operands(1)
        requireNumericAndTimeInterval(left, right)
        generateBinaryArithmeticOperator(ctx, "*", resultType, left, right)

      case DIVIDE | DIVIDE_INTEGER if isNumeric(resultType) =>
        val left = operands.head
        val right = operands(1)
        requireNumeric(left)
        requireNumeric(right)
        generateBinaryArithmeticOperator(ctx, "/", resultType, left, right)

      case MOD if isNumeric(resultType) =>
        val left = operands.head
        val right = operands(1)
        requireNumeric(left)
        requireNumeric(right)
        generateBinaryArithmeticOperator(ctx, "%", resultType, left, right)

      case UNARY_MINUS if isNumeric(resultType) =>
        val operand = operands.head
        requireNumeric(operand)
        generateUnaryArithmeticOperator(ctx, "-", resultType, operand)

      case UNARY_MINUS if isTimeInterval(resultType) =>
        val operand = operands.head
        requireTimeInterval(operand)
        generateUnaryIntervalPlusMinus(ctx, plus = false, resultType, operand)

      case UNARY_PLUS if isNumeric(resultType) =>
        val operand = operands.head
        requireNumeric(operand)
        generateUnaryArithmeticOperator(ctx, "+", resultType, operand)

      case UNARY_PLUS if isTimeInterval(resultType) =>
        val operand = operands.head
        requireTimeInterval(operand)
        generateUnaryIntervalPlusMinus(ctx, plus = true, resultType, operand)

      // comparison
      case EQUALS =>
        val left = operands.head
        val right = operands(1)
        generateEquals(ctx, left, right, resultType)

      case IS_DISTINCT_FROM =>
        val left = operands.head
        val right = operands(1)
        generateIsDistinctFrom(ctx, left, right, resultType)

      case IS_NOT_DISTINCT_FROM =>
        val left = operands.head
        val right = operands(1)
        generateIsNotDistinctFrom(ctx, left, right, resultType)

      case NOT_EQUALS =>
        val left = operands.head
        val right = operands(1)
        generateNotEquals(ctx, left, right, resultType)

      case GREATER_THAN =>
        val left = operands.head
        val right = operands(1)
        requireComparable(left)
        requireComparable(right)
        generateComparison(ctx, ">", left, right, resultType)

      case GREATER_THAN_OR_EQUAL =>
        val left = operands.head
        val right = operands(1)
        requireComparable(left)
        requireComparable(right)
        generateComparison(ctx, ">=", left, right, resultType)

      case LESS_THAN =>
        val left = operands.head
        val right = operands(1)
        requireComparable(left)
        requireComparable(right)
        generateComparison(ctx, "<", left, right, resultType)

      case LESS_THAN_OR_EQUAL =>
        val left = operands.head
        val right = operands(1)
        requireComparable(left)
        requireComparable(right)
        generateComparison(ctx, "<=", left, right, resultType)

      case IS_NULL =>
        val operand = operands.head
        generateIsNull(ctx, operand, resultType)

      case IS_NOT_NULL =>
        val operand = operands.head
        generateIsNotNull(ctx, operand, resultType)

      // logic
      case AND =>
        operands.reduceLeft {
          (left: GeneratedExpression, right: GeneratedExpression) =>
            requireBoolean(left)
            requireBoolean(right)
            generateAnd(ctx, left, right, resultType)
        }

      case OR =>
        operands.reduceLeft {
          (left: GeneratedExpression, right: GeneratedExpression) =>
            requireBoolean(left)
            requireBoolean(right)
            generateOr(ctx, left, right, resultType)
        }

      case NOT =>
        val operand = operands.head
        requireBoolean(operand)
        generateNot(ctx, operand, resultType)

      case CASE =>
        generateIfElse(ctx, operands, resultType)

      case COALESCE =>
        generateCoalesce(ctx, operands, resultType)

      case IS_TRUE =>
        val operand = operands.head
        requireBoolean(operand)
        generateIsTrue(operand, resultType)

      case IS_NOT_TRUE =>
        val operand = operands.head
        requireBoolean(operand)
        generateIsNotTrue(operand, resultType)

      case IS_FALSE =>
        val operand = operands.head
        requireBoolean(operand)
        generateIsFalse(operand, resultType)

      case IS_NOT_FALSE =>
        val operand = operands.head
        requireBoolean(operand)
        generateIsNotFalse(operand, resultType)

      // casting
      case CAST =>
        generateCast(
          ctx,
          operands.head,
          resultType,
          nullOnFailure = ctx.tableConfig
            .get(ExecutionConfigOptions.TABLE_EXEC_LEGACY_CAST_BEHAVIOUR)
            .isEnabled)

      case TRY_CAST =>
        generateCast(ctx, operands.head, resultType, nullOnFailure = true)

      // Reinterpret
      case REINTERPRET =>
        val operand = operands.head
        generateReinterpret(ctx, operand, resultType)

      // as / renaming
      case AS =>
        operands.head

      case DESCRIPTOR =>
        generateDescriptor(ctx, operands, resultType)

      // rows
      case ROW =>
        generateRow(ctx, resultType, operands)

      // arrays
      case ARRAY_VALUE_CONSTRUCTOR =>
        generateArray(ctx, resultType, operands)

      // maps
      case MAP_VALUE_CONSTRUCTOR =>
        generateMap(ctx, resultType, operands)

      case ITEM =>
        generateItem(ctx, operands, resultType)

      case ITEM_V1 =>
        generateItem(ctx, operands, elementTypeV1(operands, resultType))

      case CARDINALITY =>
        operands.head.resultType match {
          case t: LogicalType if TypeCheckUtils.isArray(t) =>
            val array = operands.head
            generateArrayCardinality(ctx, array, resultType)

          case t: LogicalType if TypeCheckUtils.isMap(t) =>
            val map = operands.head
            generateMapCardinality(ctx, map, resultType)

          case _ => throw new CodeGenException("Expect an array or a map.")
        }

      case ELEMENT =>
        val array = operands.head
        requireArray(array)
        generateArrayElement(ctx, array, resultType)

      case ELEMENT_V1 =>
        val array = operands.head
        requireArray(array)
        generateArrayElement(ctx, array, elementTypeV1(operands, resultType))

      case DOT =>
        generateDot(ctx, operands, resultType)

      case DOT_V1 =>
        generateDot(ctx, operands, elementTypeV1(operands, resultType))

      case PROCTIME =>
        // attribute is proctime indicator.
        // We use a null literal and generate a timestamp when we need it.
        generateNullLiteral(new LocalZonedTimestampType(true, TimestampKind.PROCTIME, 3))

      case PROCTIME_MATERIALIZE =>
        generateProctimeTimestamp(ctx, contextTerm)

      case STREAMRECORD_TIMESTAMP =>
        generateRowtimeAccess(ctx, contextTerm, false)

      // the signatures FunctionGenerator has; any other fails there as before
      case JSON_EXISTS
          if operands.head.resultType.is(LogicalTypeFamily.CHARACTER_STRING)
            && operands(1).resultType.is(LogicalTypeRoot.CHAR) =>
        JsonCodeGenUtils.generateJsonExists(ctx, resultType, operands, jsonFunctionReader(call))

      case JSON_VALUE =>
        new JsonValueCallGen(jsonFunctionReader(call)).generate(ctx, operands, resultType)

      case JSON_QUERY =>
        new JsonQueryCallGen(jsonFunctionReader(call)).generate(ctx, operands, resultType)

      case JSON_OBJECT =>
        new JsonObjectCallGen(call, rexProgram).generate(ctx, operands, resultType)

      case JSON_ARRAY =>
        new JsonArrayCallGen(call, rexProgram).generate(ctx, operands, resultType)

      case _: SqlThrowExceptionFunction =>
        val nullValue = generateNullLiteral(resultType)
        val code =
          s"""
             |${operands.map(_.code).mkString("\n")}
             |${nullValue.code}
             |org.apache.flink.util.ExceptionUtils.rethrow(
             |  new org.apache.flink.table.api.TableRuntimeException(${operands.head.resultTerm}.toString()));
             |""".stripMargin
        GeneratedExpression(nullValue.resultTerm, nullValue.nullTerm, code, resultType)

      case ssf: ScalarSqlFunction =>
        new ScalarFunctionCallGen(
          ssf.makeFunction(getOperandLiterals(operands), operands.map(_.resultType).toArray))
          .generate(ctx, operands, resultType)

      case tsf: TableSqlFunction =>
        new TableFunctionCallGen(
          call,
          tsf.makeFunction(getOperandLiterals(operands), operands.map(_.resultType).toArray))
          .generate(ctx, operands, resultType)

      case bsf: BridgingSqlFunction =>
        bsf.getDefinition match {

          case BuiltInFunctionDefinitions.CURRENT_WATERMARK =>
            generateWatermark(ctx, contextTerm, resultType)

          case BuiltInFunctionDefinitions.GREATEST =>
            operands.foreach(operand => requireComparable(operand))
            generateGreatestLeast(ctx, resultType, operands)

          case BuiltInFunctionDefinitions.LEAST =>
            operands.foreach(operand => requireComparable(operand))
            generateGreatestLeast(ctx, resultType, operands, greatest = false)

          case BuiltInFunctionDefinitions.JSON_STRING =>
            new JsonStringCallGen(call, rexProgram).generate(ctx, operands, resultType)

          case BuiltInFunctionDefinitions.PARSE_JSON =>
            JsonCodeGenUtils.generateParseJson(
              ctx,
              resultType,
              operands,
              false,
              parseJsonReader(call))

          case BuiltInFunctionDefinitions.TRY_PARSE_JSON =>
            JsonCodeGenUtils.generateParseJson(
              ctx,
              resultType,
              operands,
              true,
              parseJsonReader(call))

          case BuiltInFunctionDefinitions.JSON_LENGTH =>
            JsonCodeGenUtils.generateJsonLength(ctx, resultType, operands, jsonFunctionReader(call))

          case BuiltInFunctionDefinitions.JSON_TYPE =>
            JsonCodeGenUtils.generateJsonType(ctx, resultType, operands, jsonFunctionReader(call))

          case BuiltInFunctionDefinitions.PARSE_XML =>
            XmlCodeGenUtils.generateParseXml(ctx, resultType, operands)

          case BuiltInFunctionDefinitions.TRY_PARSE_XML =>
            XmlCodeGenUtils.generateTryParseXml(ctx, resultType, operands)

          case BuiltInFunctionDefinitions.INTERNAL_HASHCODE =>
            new HashCodeCallGen().generate(ctx, operands, resultType)

          case BuiltInFunctionDefinitions.AGG_DECIMAL_PLUS |
              BuiltInFunctionDefinitions.HIVE_AGG_DECIMAL_PLUS =>
            val left = operands.head
            val right = operands(1)
            generateBinaryArithmeticOperator(ctx, "+", resultType, left, right)

          case BuiltInFunctionDefinitions.AGG_DECIMAL_MINUS =>
            val left = operands.head
            val right = operands(1)
            generateBinaryArithmeticOperator(ctx, "-", resultType, left, right)

          case BuiltInFunctionDefinitions.JSON =>
            new JsonCallGen().generate(ctx, operands, FlinkTypeFactory.toLogicalType(call.getType))

          case BuiltInFunctionDefinitions.REGEXP =>
            StringCallGen.generateRegExp(ctx, operands, resultType)

          case BuiltInFunctionDefinitions.REGEXP_EXTRACT =>
            StringCallGen.generateRegexpExtract(ctx, operands, resultType)

          case BuiltInFunctionDefinitions.REGEXP_REPLACE =>
            StringCallGen.generateRegexpReplace(ctx, operands, resultType)

          case BuiltInFunctionDefinitions.COALESCE | BuiltInFunctionDefinitions.IF_NULL =>
            generateCoalesce(ctx, operands, resultType)

          case _ =>
            new BridgingSqlFunctionCallGen(call, rexProgram).generate(ctx, operands, resultType)
        }

      // advanced scalar functions
      case sqlOperator: SqlOperator =>
        StringCallGen
          .generateCallExpression(ctx, call.getOperator, operands, resultType)
          .getOrElse {
            FunctionGenerator
              .getInstance(ctx.tableConfig)
              .getCallGenerator(sqlOperator, operands.map(expr => expr.resultType), resultType)
              .getOrElse(
                throw new CodeGenException(
                  s"Unsupported call: " +
                    s"$sqlOperator(${operands.map(_.resultType).mkString(", ")}) \n" +
                    s"If you think this function should be supported, " +
                    s"you can create an issue and start a discussion for it."))
              .generate(ctx, operands, resultType)
          }

      // unknown or invalid
      case call @ _ =>
        val explainCall = s"$call(${operands.map(_.resultType).mkString(", ")})"
        throw new CodeGenException(s"Unsupported call: $explainCall")
    }
  }

  private def generateJsonCall(operand: RexNode) = {
    // After unification of projections + condition into a single RexProgram, structurally
    // identical sub-expressions are collapsed into one exprList entry referenced via
    // RexLocalRef. JSON_OBJECT/JSON_ARRAY operands recognised as JSON via
    // isSupportedJsonOperand may therefore arrive here as a RexLocalRef; resolve it back to
    // the underlying RexCall before casting.
    val jsonCall = FlinkRexUtil
      .expandLocalRef(operand, CodeGenUtils.getExprsFromProgramOrNull(rexProgram))
      .asInstanceOf[RexCall]
    val jsonOperands = jsonCall.getOperands.map(_.accept(this))
    generateCallExpression(
      ctx,
      jsonCall,
      jsonOperands,
      FlinkTypeFactory.toLogicalType(jsonCall.getType))
  }

  def getOperandLiterals(operands: Seq[GeneratedExpression]): Array[AnyRef] = {
    operands.map {
      expr =>
        expr.literalValue match {
          case None => null
          case Some(literal) =>
            getConverterForDataType(fromLogicalTypeToDataType(expr.resultType))
              .asInstanceOf[DataFormatConverter[AnyRef, AnyRef]]
              .toExternal(literal.asInstanceOf[AnyRef])
        }
    }.toArray
  }

  private def isDeterministicThroughProgram(node: RexNode): Boolean =
    ShortcutUtils.isDeterministicThroughProgram(
      node,
      CodeGenUtils.getExprsFromProgramOrNull(rexProgram))

  override def visitNodeAndFieldIndex(
      nodeAndFieldIndex: RexNodeAndFieldIndex): GeneratedExpression = {
    throw new CodeGenException("RexNodeAndFieldIndex are not supported yet.")
  }
}
