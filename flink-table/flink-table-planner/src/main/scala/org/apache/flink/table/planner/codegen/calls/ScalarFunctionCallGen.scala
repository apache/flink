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
package org.apache.flink.table.planner.codegen.calls

import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.java.typeutils.GenericTypeInfo
import org.apache.flink.table.functions.ScalarFunction
import org.apache.flink.table.planner.codegen.{CodeGeneratorContext, GeneratedExpression, GenerateUtils}
import org.apache.flink.table.planner.codegen.CodeGenUtils._
import org.apache.flink.table.planner.codegen.calls.ScalarFunctionCallGen.prepareFunctionArgs
import org.apache.flink.table.planner.functions.utils.UserDefinedFunctionUtils
import org.apache.flink.table.planner.functions.utils.UserDefinedFunctionUtils._
import org.apache.flink.table.runtime.types.LogicalTypeDataTypeConverter
import org.apache.flink.table.runtime.types.LogicalTypeDataTypeConverter.fromLogicalTypeToDataType
import org.apache.flink.table.types.DataType
import org.apache.flink.table.types.extraction.ExtractionUtils
import org.apache.flink.table.types.logical.LogicalType
import org.apache.flink.table.types.utils.TypeConversions.fromLegacyInfoToDataType

import org.apache.calcite.rex.{RexCall, RexProgram}

/**
 * Generates a call to user-defined [[ScalarFunction]].
 *
 * @param call
 *   the call of the function
 * @param rexProgram
 *   the program that the operands of the call may refer to, can be null
 * @param scalarFunction
 *   user-defined [[ScalarFunction]] that might be overloaded
 */
class ScalarFunctionCallGen(call: RexCall, rexProgram: RexProgram, scalarFunction: ScalarFunction)
  extends CallGenerator {

  override def generate(
      ctx: CodeGeneratorContext,
      operands: Seq[GeneratedExpression],
      returnType: LogicalType): GeneratedExpression = {
    val operandTypes = operands.map(_.resultType).toArray
    // determine function method and result class
    val resultClass = getResultTypeClassOfScalarFunction(scalarFunction, operandTypes)

    // convert parameters for function (output boxing)
    val parameters = prepareUDFArgs(ctx, operands, scalarFunction)

    // generate function call
    val functionReference = ctx.addReusableFunction(scalarFunction)
    val resultTypeTerm = if (resultClass.isPrimitive) {
      primitiveTypeTermForType(returnType)
    } else {
      boxedTypeTermForType(returnType)
    }
    val resultTerm = ctx.addReusableLocalVariable(resultTypeTerm, "result")
    val evalResult = s"$functionReference.eval(${parameters.map(_.resultTerm).mkString(", ")})"
    val resultExternalType =
      UserDefinedFunctionUtils.getResultTypeOfScalarFunction(scalarFunction, operandTypes)
    val setResult = {
      if (resultClass.isPrimitive && isInternalClass(resultExternalType)) {
        s"$resultTerm = $evalResult;"
      } else {
        val javaTerm = newName(ctx, "javaResult")
        // it maybe a Internal class, so use resultClass is most safety.
        val boxedResultClass = ExtractionUtils.primitiveToWrapper(resultClass)
        val javaTypeTerm = boxedResultClass.getCanonicalName
        val resultExternalTypeWithResultClass =
          if (
            LogicalTypeDataTypeConverter
              .fromDataTypeToLogicalType(resultExternalType)
              .supportsOutputConversion(boxedResultClass)
          ) {
            // resultClass of HiveScalarFunction is Object, which cannot be a valid
            // conversion class
            resultExternalType.bridgedTo(boxedResultClass)
          } else {
            resultExternalType
          }
        val internal = genToInternalIfNeeded(ctx, resultExternalTypeWithResultClass, javaTerm)
        s"""
           |$javaTypeTerm $javaTerm = ($javaTypeTerm) $evalResult;
           |$resultTerm = $javaTerm == null ? null : ($internal);
            """.stripMargin
      }
    }

    val functionCallCode =
      s"""
         |${parameters.map(_.code).mkString("\n")}
         |$setResult
         |""".stripMargin

    // convert result of function to internal representation (input unboxing)
    val resultUnboxing = if (resultClass.isPrimitive) {
      GenerateUtils.generateNonNullField(returnType, resultTerm)
    } else {
      GenerateUtils.generateInputFieldUnboxing(ctx, returnType, resultTerm, resultTerm)
    }
    resultUnboxing.copy(code = s"""
                                  |$functionCallCode
                                  |${resultUnboxing.code}
                                  |""".stripMargin)
  }

  def prepareUDFArgs(
      ctx: CodeGeneratorContext,
      operands: Seq[GeneratedExpression],
      func: ScalarFunction): Array[GeneratedExpression] = {
    // get the expanded parameter types
    var paramClasses = getEvalMethodSignature(func, operands.map(_.resultType).toArray)
    val operandsFromUdf = BridgingFunctionGenUtil.findOperandsFromUdf(call, rexProgram)
    val callOperands =
      BridgingFunctionGenUtil.copyArgumentsIfNeeded(ctx, operands, paramClasses, operandsFromUdf)
    prepareFunctionArgs(ctx, callOperands, paramClasses, func.getParameterTypes(paramClasses))
  }

  def genToInternalIfNeeded(ctx: CodeGeneratorContext, t: DataType, term: String): String = {
    if (isInternalClass(t)) {
      s"(${boxedTypeTermForType(LogicalTypeDataTypeConverter.fromDataTypeToLogicalType(t))}) $term"
    } else {
      genToInternalConverter(ctx, t, term)
    }
  }

}

object ScalarFunctionCallGen {

  def prepareFunctionArgs(
      ctx: CodeGeneratorContext,
      operands: Seq[GeneratedExpression],
      parameterClasses: Array[Class[_]],
      parameterTypes: Array[TypeInformation[_]]): Array[GeneratedExpression] = {

    val signatureTypes = parameterTypes.zipWithIndex.map {
      case (t: GenericTypeInfo[_], i) =>
        // we don't trust GenericType, like Row and RowData and LocalTime
        val returnType = fromLogicalTypeToDataType(operands(i).resultType)
        if (operands(i).resultType.supportsOutputConversion(t.getTypeClass)) {
          returnType.bridgedTo(t.getTypeClass)
        } else {
          returnType
        }
      case (t, _) => fromLegacyInfoToDataType(t)
    }

    parameterClasses.zipWithIndex.zip(operands).map {
      case ((paramClass, i), operandExpr) =>
        if (paramClass.isPrimitive && isInternalClass(signatureTypes(i))) {
          operandExpr
        } else {
          val boxedParamClass = ExtractionUtils.primitiveToWrapper(paramClass)
          val signatureType =
            if (
              signatureTypes(i).getLogicalType
                .supportsOutputConversion(boxedParamClass)
            ) {
              signatureTypes(i).bridgedTo(boxedParamClass)
            } else {
              signatureTypes(i)
            }
          val externalResultTerm = genToExternalConverterAll(ctx, signatureType, operandExpr)
          operandExpr.copy(resultTerm = externalResultTerm)
        }
    }
  }

}
