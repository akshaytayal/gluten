/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.gluten.expression

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.{ProjectExecTransformer, VeloxWholeStageTransformerSuite}

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Cast, Expression, Upper}
import org.apache.spark.sql.execution.ProjectExec
import org.apache.spark.sql.types.{DoubleType, IntegerType, LongType, StringType}

class VeloxExpressionExtensionSuite extends VeloxWholeStageTransformerSuite {

  import VeloxExpressionExtensionSuite._
  import testImplicits._

  override protected val resourcePath: String = ""
  override protected val fileFormat: String = "parquet"

  private def withExtension(extension: ExpressionExtension)(body: => Unit): Unit = {
    assert(ExpressionExtension.register(extension))
    try {
      body
    } finally {
      ExpressionExtension.resetForTesting()
    }
  }

  test("an extension converter takes precedence over the built-in conversion") {
    val a = AttributeReference("a", IntegerType)()
    def convert(cast: Cast): ExpressionTransformer =
      ExpressionConverter.replaceWithExpressionTransformer(cast, Seq(a))
    withExtension(CastExtension) {
      val replaced = convert(Cast(a, LongType))
      assert(replaced.substraitExprName == CastExtension.ReplacedName)
      assert(replaced.children.map(_.original) == Seq(a))

      val wrapped = convert(Cast(a, DoubleType))
      assert(wrapped.substraitExprName == CastExtension.WrapperName)
      assert(wrapped.children.map(_.getClass) == Seq(classOf[CastTransformer]))

      // The extension returns None for other casts, so they keep the built-in conversion.
      assert(convert(Cast(a, StringType)).isInstanceOf[CastTransformer])
    }
  }

  test("an extension mapping takes precedence over the built-in mapping") {
    withTempPath {
      path =>
        Seq("Ab").toDF("s").write.parquet(path.getCanonicalPath)
        def upper(): DataFrame = spark.read.parquet(path.getCanonicalPath).selectExpr("upper(s)")

        withExtension(UpperAsLowerExtension) {
          val df = upper()
          checkAnswer(df, Row("ab"))
          checkGlutenPlan[ProjectExecTransformer](df)

          // The blacklist applies to the names an extension maps to.
          withSQLConf(GlutenConfig.EXPRESSION_BLACK_LIST.key -> ExpressionNames.LOWER) {
            val fallback = upper()
            checkAnswer(fallback, Row("AB"))
            checkSparkPlan[ProjectExec](fallback)
          }
        }
    }
  }
}

object VeloxExpressionExtensionSuite {
  object CastExtension extends ExpressionExtension {
    val ReplacedName = "test_cast_to_long"
    val WrapperName = "test_cast_wrapper"

    override def convertibleExpressionClasses: Set[Class[_]] = Set(classOf[Cast])

    override def convert(
        expr: Expression,
        context: ExpressionExtension.ConversionContext): Option[ExpressionTransformer] =
      expr.dataType match {
        case LongType =>
          Some(
            GenericExpressionTransformer(
              ReplacedName,
              expr.children.map(context.convertChild),
              expr))
        case DoubleType =>
          Some(GenericExpressionTransformer(WrapperName, Seq(context.convertNext()), expr))
        case _ => None
      }
  }

  object UpperAsLowerExtension extends ExpressionExtension {
    override def expressionMappings: Seq[Sig] = Seq(Sig[Upper](ExpressionNames.LOWER))
  }
}
