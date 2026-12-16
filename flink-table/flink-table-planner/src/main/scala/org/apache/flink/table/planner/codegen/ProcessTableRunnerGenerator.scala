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

import org.apache.flink.api.common.functions.OpenContext
import org.apache.flink.api.common.state.{ListState, MapState, ValueState}
import org.apache.flink.table.api.ValidationException
import org.apache.flink.table.api.dataview.{DataView, ListView, MapView, ValueView}
import org.apache.flink.table.connector.ChangelogMode
import org.apache.flink.table.data.RowData
import org.apache.flink.table.data.conversion.RowRowConverter
import org.apache.flink.table.functions.{FunctionDefinition, ProcessTableFunction, UserDefinedFunction, UserDefinedFunctionHelper}
import org.apache.flink.table.functions.UserDefinedFunctionHelper.{validateClassForRuntime, PROCESS_TABLE_EVAL, PROCESS_TABLE_ON_TIMER}
import org.apache.flink.table.planner.calcite.{FlinkTypeFactory, RexTableArgCall}
import org.apache.flink.table.planner.codegen.CodeGenUtils._
import org.apache.flink.table.planner.codegen.GeneratedExpression.{NEVER_NULL, NO_CODE}
import org.apache.flink.table.planner.codegen.Indenter.toISC
import org.apache.flink.table.planner.codegen.calls.{BridgingFunctionGenUtil, ScalarOperatorGens}
import org.apache.flink.table.planner.codegen.calls.BridgingFunctionGenUtil.{verifyFunctionAwareOutputType, DefaultExpressionEvaluatorFactory}
import org.apache.flink.table.planner.delegation.PlannerBase
import org.apache.flink.table.planner.functions.bridging.BridgingSqlFunction
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalProcessTableFunction
import org.apache.flink.table.planner.utils.JavaScalaConversionUtil.toScala
import org.apache.flink.table.runtime.dataview.DataViewUtils
import org.apache.flink.table.runtime.dataview.StateListView.KeyedStateListView
import org.apache.flink.table.runtime.dataview.StateMapView.KeyedStateMapViewWithKeysNotNull
import org.apache.flink.table.runtime.dataview.StateValueView.KeyedStateValueView
import org.apache.flink.table.runtime.generated.{GeneratedProcessTableRunner, ProcessTableRunner}
import org.apache.flink.table.types.DataType
import org.apache.flink.table.types.extraction.ExtractionUtils
import org.apache.flink.table.types.inference.{TypeInference, TypeInferenceUtil}
import org.apache.flink.table.types.inference.TypeInferenceUtil.StateInfo
import org.apache.flink.table.types.logical.LogicalType
import org.apache.flink.table.types.logical.utils.{LogicalTypeCasts, LogicalTypeChecks}
import org.apache.flink.types.Row

import org.apache.calcite.rex.{RexCall, RexNode}

import java.util

import scala.collection.JavaConverters._

/** Code generator for [[ProcessTableRunner]]. */
object ProcessTableRunnerGenerator {

  case class GeneratedRunnerResult(
      runner: GeneratedProcessTableRunner,
      stateInfos: util.LinkedHashMap[String, StateInfo])

  def generate(
      ctx: CodeGeneratorContext,
      udfCall: RexCall,
      inputTimeColumns: java.util.List[Integer],
      inputChangelogModes: java.util.List[ChangelogMode],
      outputChangelogMode: ChangelogMode,
      inputUpsertKeys: java.util.List[java.util.List[Array[Int]]]): GeneratedRunnerResult = {
    val function: BridgingSqlFunction = udfCall.getOperator.asInstanceOf[BridgingSqlFunction]
    val definition: FunctionDefinition = function.getDefinition
    val dataTypeFactory = function.getDataTypeFactory
    val rexFactory = function.getRexFactory
    val functionName = function.getName
    val returnType = FlinkTypeFactory.toLogicalType(udfCall.getType)

    // For specialized functions, this call context is able to provide the final changelog modes.
    // Thus, functions can reconfigure themselves for the exact use case.
    // Including updating their state layout.
    val callContext =
      function.toCallContext(
        udfCall,
        inputTimeColumns,
        inputChangelogModes,
        outputChangelogMode,
        inputUpsertKeys)

    // Create the final UDF for runtime
    val udf = UserDefinedFunctionHelper.createSpecializedFunction(
      functionName,
      definition,
      callContext,
      classOf[PlannerBase].getClassLoader,
      ctx.tableConfig,
      new DefaultExpressionEvaluatorFactory(ctx.tableConfig, ctx.classLoader, rexFactory)
    )
    val functionTerm = ctx.addReusableFunction(udf)
    val inference = udf.getTypeInference(dataTypeFactory)
    val castCallContext = TypeInferenceUtil.castArguments(inference, callContext, null, true)

    // Enrich argument types with conversion class
    val enrichedArgumentDataTypes = toScala(castCallContext.getArgumentDataTypes)

    // Enrich output types with conversion class
    val enrichedOutputDataType =
      TypeInferenceUtil.inferOutputType(castCallContext, inference.getOutputTypeStrategy)
    verifyFunctionAwareOutputType(returnType, enrichedOutputDataType, udf)

    // Derive state type with conversion class.
    // This happens after specialization such that the state entries can be highly
    // specialized to the call.
    val stateInfos =
      TypeInferenceUtil.inferStateInfos(castCallContext, inference.getStateTypeStrategies)
    val stateDataTypes = stateInfos.asScala.values.map(_.getDataType).toSeq
    stateDataTypes.foreach(ExtractionUtils.checkStateDataType)
    verifyBroadcastStateInfos(stateInfos)

    val stateHandlesTerm = "stateHandles"
    val stateEntries = stateInfos.asScala.values.zipWithIndex.toSeq
    val externalStateOperands =
      generateStateToFunction(ctx, stateEntries, stateHandlesTerm)
    val stateFromFunctionCode =
      generateStateFromFunction(ctx, stateEntries, externalStateOperands, stateHandlesTerm)

    // Generate result collector
    val resultCollectorTerm =
      BridgingFunctionGenUtil.generateResultCollector(ctx, enrichedOutputDataType, returnType)
    val setCollectorCode = s"$functionTerm.setCollector($resultCollectorTerm);"
    ctx.addReusableOpenStatement(setCollectorCode)

    // Generate call to eval()
    val evalCallCode = generateEvalCode(
      ctx,
      udfCall,
      enrichedArgumentDataTypes,
      wrapBroadcastContext(stateEntries, externalStateOperands, inference),
      stateDataTypes,
      udf,
      functionName,
      functionTerm,
      resultCollectorTerm,
      stateFromFunctionCode
    )

    // Generate call to onTimer()
    val onTimerCallCode = generateOnTimerCode(
      externalStateOperands,
      stateDataTypes,
      udf,
      functionName,
      functionTerm,
      resultCollectorTerm,
      stateFromFunctionCode)

    // Generate runner
    val name = newName(ctx, "ProcessTableRunner")
    val code =
      j"""
      public final class $name
          extends ${className[ProcessTableRunner]} {

        ${ctx.reuseMemberCode()}

        public $name(Object[] references) throws Exception {
          ${ctx.reuseInitCode()}
        }

        @Override
        public void open(${className[OpenContext]} openContext) throws Exception {
          ${ctx.reuseOpenCode()}
        }

        @Override
        public void callEval() throws Exception {
          ${ctx.reuseLocalVariableCode()}
          $evalCallCode
          $stateFromFunctionCode
        }

        @Override
        public void callOnTimer() throws Exception {
          ${ctx.reuseLocalVariableCode()}
          $onTimerCallCode
        }

        @Override
        public void close() throws Exception {
          ${ctx.reuseCloseCode()}
        }

        ${ctx.reuseInnerClassDefinitionCode()}
      }
    """.stripMargin

    val generatedRunner =
      new GeneratedProcessTableRunner(name, code, ctx.references.toArray, ctx.tableConfig)

    GeneratedRunnerResult(generatedRunner, stateInfos)
  }

  private def verifyBroadcastStateInfos(stateInfos: util.LinkedHashMap[String, StateInfo]): Unit = {
    stateInfos.asScala
      .filter { case (_, stateInfo) => stateInfo.isBroadcast }
      .foreach {
        case (name, stateInfo) =>
          if (
            DataViewUtils.isDataView(stateInfo.getDataType.getLogicalType, classOf[ListView[_]])
          ) {
            throw new ValidationException(
              s"Broadcast state entry '$name' must not be a ListView. " +
                s"Use a MapView, ValueView, or an eager value state instead.")
          }
          if (stateInfo.getTimeToLive.isPresent) {
            throw new ValidationException(
              s"Broadcast state entry '$name' must not declare a time-to-live (TTL).")
          }
      }
  }

  /**
   * Keyed state has no key context while processing a table with broadcast semantics. In this case,
   * the function receives null for all state entries that are scoped to a set.
   */
  private def wrapBroadcastContext(
      stateEntries: Seq[(StateInfo, Int)],
      externalStateOperands: Seq[GeneratedExpression],
      inference: TypeInference): Seq[GeneratedExpression] = {
    val hasBroadcastTables = toScala(inference.getStaticArguments)
      .exists(StreamPhysicalProcessTableFunction.hasBroadcastTables)
    if (!hasBroadcastTables) {
      return externalStateOperands
    }
    stateEntries.map {
      case (stateInfo, pos) =>
        val operand = externalStateOperands(pos)
        if (stateInfo.isBroadcast) {
          operand
        } else {
          operand.copy(resultTerm = s"(isProcessingBroadcast() ? null : ${operand.resultTerm})")
        }
    }
  }

  private def generateStateToFunction(
      ctx: CodeGeneratorContext,
      stateEntries: Seq[(StateInfo, Int)],
      stateHandlesTerm: String): Seq[GeneratedExpression] = {
    stateEntries.map {
      case (stateInfo, pos) =>
        val stateDataType = stateInfo.getDataType
        val stateType = stateDataType.getLogicalType
        val externalStateTypeTerm = typeTerm(stateDataType.getConversionClass)
        val externalStateTerm = newName(ctx, "externalState")

        val externalStateCode = if (DataViewUtils.isDataView(stateType, classOf[DataView])) {
          generateDataViewStateToFunction(
            ctx,
            stateHandlesTerm,
            pos,
            stateType,
            externalStateTypeTerm,
            externalStateTerm)
          NO_CODE
        } else {
          DataViewUtils.checkForInvalidDataViews(stateType)
          generateValueStateToFunction(
            ctx,
            stateHandlesTerm,
            pos,
            externalStateTypeTerm,
            externalStateTerm,
            stateDataType)
        }

        GeneratedExpression(s"$externalStateTerm", NEVER_NULL, externalStateCode, stateType)
    }
  }

  private def generateDataViewStateToFunction(
      ctx: CodeGeneratorContext,
      stateHandlesTerm: String,
      pos: Int,
      stateType: LogicalType,
      externalStateTypeTerm: String,
      externalStateTerm: String): Unit = {
    ctx.addReusableMember(s"private $externalStateTypeTerm $externalStateTerm;")

    val (constructor, stateHandleTypeTerm, extraArgs) =
      if (DataViewUtils.isDataView(stateType, classOf[ListView[_]])) {
        (className[KeyedStateListView[_, _]], className[ListState[_]], "")
      } else if (DataViewUtils.isDataView(stateType, classOf[MapView[_, _]])) {
        (
          className[KeyedStateMapViewWithKeysNotNull[_, _, _]],
          className[MapState[_, _]],
          s", !$stateHandlesTerm[$pos].hasTimeToLive()")
      } else if (DataViewUtils.isDataView(stateType, classOf[ValueView[_]])) {
        (className[KeyedStateValueView[_, _]], className[ValueState[_]], "")
      } else {
        throw new IllegalStateException(s"Unsupported data view state type: $stateType")
      }

    val openCode =
      s"""
         |$externalStateTerm = new $constructor(($stateHandleTypeTerm) $stateHandlesTerm[$pos].getState()$extraArgs);
         """.stripMargin
    ctx.addReusableOpenStatement(openCode)
  }

  private def generateValueStateToFunction(
      ctx: CodeGeneratorContext,
      stateHandlesTerm: String,
      pos: Int,
      externalStateTypeTerm: String,
      externalStateTerm: String,
      stateDataType: DataType): String = {
    val stateEntryTerm = s"$stateHandlesTerm[$pos].getToFunction()"
    val converterCode = genToExternalConverter(ctx, stateDataType, stateEntryTerm)

    val constructorCode = stateDataType.getConversionClass match {
      case rowType if rowType == classOf[Row] =>
        // This allows us to retrieve the converter term that has been generated
        // in genToExternalConverter(). The converter is able to create named positions
        // for row fields.
        val converterTerm = ctx.addReusableConverter(stateDataType)
        s"((${className[RowRowConverter]}) $converterTerm).createEmptyRow()"
      case rowType if rowType == classOf[RowData] =>
        val fieldCount = LogicalTypeChecks.getFieldCount(stateDataType.getLogicalType)
        s"new $GENERIC_ROW($fieldCount)"
      case structuredType @ _ => s"new ${className(structuredType)}()"
    }

    s"""
       |final $externalStateTypeTerm $externalStateTerm;
       |if ($stateEntryTerm == null) {
       |  $externalStateTerm = $constructorCode;
       |} else {
       |  $externalStateTerm = $converterCode;
       |}
       |""".stripMargin
  }

  private def generateStateFromFunction(
      ctx: CodeGeneratorContext,
      stateEntries: Seq[(StateInfo, Int)],
      externalStateOperands: Seq[GeneratedExpression],
      stateHandlesTerm: String): String = {
    stateEntries
      .map {
        case (stateInfo, pos) =>
          val stateDataType = stateInfo.getDataType
          val stateType = stateDataType.getLogicalType

          if (DataViewUtils.isDataView(stateType, classOf[DataView])) {
            NO_CODE
          } else {
            val stateHandleTerm = s"$stateHandlesTerm[$pos]"
            val externalStateOperandTerm = externalStateOperands(pos).resultTerm
            s"$stateHandleTerm.setFromFunction($stateHandleTerm.isCleared() ? null : " +
              s"${genToInternalConverter(ctx, stateDataType)(externalStateOperandTerm)});"
          }
      }
      .filter(c => c != NO_CODE)
      .mkString("\n")
  }

  private def generateEvalOperands(
      ctx: CodeGeneratorContext,
      call: RexCall,
      enrichedArgumentDataTypes: Seq[DataType],
      inputIndexTerm: String,
      inputRowTerm: String): Seq[GeneratedExpression] = {
    val generator = new ExprCodeGenerator(ctx, false)

    // Generate (potentially cast) operands
    call.getOperands.asScala
      .zip(enrichedArgumentDataTypes)
      .map {
        case (tableArgCall: RexTableArgCall, targetDataType: DataType) =>
          val inputIndex = tableArgCall.getInputIndex
          val tableType = FlinkTypeFactory.toLogicalType(tableArgCall.getType).copy(true)
          val tableArgAccess = GeneratedExpression(
            s"$inputRowTerm",
            s"($inputIndexTerm != $inputIndex)",
            NO_CODE,
            tableType)
          val (castTableArg, hasCast) =
            castOperand(ctx, tableArgAccess, targetDataType.getLogicalType)
          val tableArgWithKind = if (hasCast) {
            // Casting a table argument to the target type (potentially) produces a fresh row that
            // defaults to RowKind.INSERT. We forward the table's underlying changelog
            // information to the eval() here.
            val rowKindCode =
              s"""
                 |if (!${castTableArg.nullTerm}) {
                 |  ${castTableArg.resultTerm}.setRowKind($inputRowTerm.getRowKind());
                 |}
                 |""".stripMargin
            castTableArg.copy(code = s"${castTableArg.code}\n$rowKindCode")
          } else {
            tableArgAccess
          }
          tableArgWithKind

        case (rexNode: RexNode, targetDataType: DataType) =>
          val scalarArg = generator.generateExpression(rexNode)
          val (castScalarArg, _) = castOperand(ctx, scalarArg, targetDataType.getLogicalType)
          castScalarArg
      }
  }

  /** Applies a cast if necessary. Also returns whether a cast was necessary. */
  private def castOperand(
      ctx: CodeGeneratorContext,
      operand: GeneratedExpression,
      targetType: LogicalType): (GeneratedExpression, Boolean) = {
    if (LogicalTypeCasts.supportsAvoidingCast(operand.resultType, targetType)) {
      return (operand, false)
    }
    val cast =
      ScalarOperatorGens.generateCast(ctx, operand, targetType, nullOnFailure = false)
    (cast, true)
  }

  private def verifyMethodImplementation(
      methodName: String,
      contextClass: Class[_],
      parameterDataTypes: Seq[DataType],
      udf: UserDefinedFunction,
      functionName: String,
      optional: Boolean): Option[Boolean] = {
    if (optional && ExtractionUtils.collectMethods(udf.getClass, methodName).isEmpty) {
      return None
    }
    val argumentClasses = parameterDataTypes.map(_.getConversionClass)
    try {
      // Try with context first
      val fullSignature = contextClass +: argumentClasses
      validateClassForRuntime(
        udf.getClass,
        methodName,
        fullSignature.toArray,
        classOf[Unit],
        functionName)
      Some(true)
    } catch {
      case _: ValidationException =>
        // Try without context also to not force people to use a context
        val minimalSignature = argumentClasses
        validateClassForRuntime(
          udf.getClass,
          methodName,
          minimalSignature.toArray,
          classOf[Unit],
          functionName)
        Some(false)
    }
  }

  private def generateEvalCode(
      ctx: CodeGeneratorContext,
      call: RexCall,
      enrichedArgumentDataTypes: Seq[DataType],
      externalStateOperands: Seq[GeneratedExpression],
      stateDataTypes: Seq[DataType],
      udf: UserDefinedFunction,
      functionName: String,
      functionTerm: String,
      resultCollectorTerm: String,
      stateFromFunctionCode: String): String = {
    val inputIndexTerm = "inputIndex"
    val inputRowTerm = "inputRow"
    val collectorTerm = "evalCollector"
    val callOperands =
      generateEvalOperands(ctx, call, enrichedArgumentDataTypes, inputIndexTerm, inputRowTerm)
    val externalCallOperands =
      BridgingFunctionGenUtil.prepareExternalOperands(ctx, callOperands, enrichedArgumentDataTypes)
    val allExternalOperands = externalStateOperands ++ externalCallOperands
    val allDataTypes = stateDataTypes ++ enrichedArgumentDataTypes

    // Find and verify suitable runtime method
    val withContext = verifyMethodImplementation(
      PROCESS_TABLE_EVAL,
      classOf[ProcessTableFunction.Context],
      allDataTypes,
      udf,
      functionName,
      optional = false)
    val contextOperand = if (withContext.get) {
      Seq("runnerContext")
    } else {
      Seq()
    }

    val methodOperands = contextOperand ++ allExternalOperands.map(_.resultTerm)

    val functionCallCode =
      s"""
         |$resultCollectorTerm.setCollector($collectorTerm);
         |${allExternalOperands.map(_.code).mkString("\n")}
         |$functionTerm.eval(${methodOperands.mkString(", ")});
         |$stateFromFunctionCode
         |""".stripMargin

    functionCallCode
  }

  private def generateOnTimerCode(
      externalStateOperands: Seq[GeneratedExpression],
      stateDataTypes: Seq[DataType],
      udf: UserDefinedFunction,
      functionName: String,
      functionTerm: String,
      resultCollectorTerm: String,
      stateFromFunctionCode: String): String = {
    val collectorTerm = "onTimerCollector"

    // Find and verify suitable runtime method
    val withContext = verifyMethodImplementation(
      PROCESS_TABLE_ON_TIMER,
      classOf[ProcessTableFunction.OnTimerContext],
      stateDataTypes,
      udf,
      functionName,
      optional = true)
    if (withContext.isEmpty) {
      return ""
    }
    val contextOperand = if (withContext.get) {
      Seq("runnerOnTimerContext")
    } else {
      Seq()
    }

    val methodOperands = contextOperand ++ externalStateOperands.map(_.resultTerm)

    val functionCallCode =
      s"""
         |$resultCollectorTerm.setCollector($collectorTerm);
         |${externalStateOperands.map(_.code).mkString("\n")}
         |$functionTerm.onTimer(${methodOperands.mkString(", ")});
         |$stateFromFunctionCode
         |""".stripMargin

    functionCallCode
  }
}
