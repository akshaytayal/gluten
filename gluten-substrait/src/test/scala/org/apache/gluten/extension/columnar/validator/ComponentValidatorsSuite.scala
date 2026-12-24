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
package org.apache.gluten.extension.columnar.validator

import org.apache.gluten.component.{clearAllForTesting, Component, WithDummyBackend}
import org.apache.gluten.config.{GlutenConfig, GlutenCoreConfig}
import org.apache.gluten.extension.injector.Injector

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.execution.{LeafExecNode, SparkPlan}
import org.apache.spark.sql.internal.SQLConf

import org.scalatest.funsuite.AnyFunSuite

class ComponentValidatorsSuite extends AnyFunSuite with WithDummyBackend {
  import ComponentValidatorsSuite._

  override protected def afterAll(): Unit = {
    try {
      // This suite registers a component of its own; do not leak it into later suites.
      clearAllForTesting()
    } finally {
      super.afterAll()
    }
  }

  private def conf: GlutenConfig = new GlutenConfig(SQLConf.get)

  test("components contribute no validators by default") {
    assert(WithDummyBackend.DummyBackend.validators(conf).isEmpty)
    assert(Validators.componentValidator(conf).validate(RestrictedLeafExec()) == Validator.Passed)
  }

  test("a component validator keeps a node on vanilla Spark with its reason") {
    RestrictingComponent.ensureRegistered()
    val validator = Validators.componentValidator(conf)
    validator.validate(RestrictedLeafExec()) match {
      case Validator.Failed(reason) => assert(reason == RestrictingValidator.Reason)
      case Validator.Passed => fail("The component validator should fail RestrictedLeafExec")
    }
    assert(validator.validate(OtherLeafExec()) == Validator.Passed)
  }
}

object ComponentValidatorsSuite {
  abstract class TestLeafExec extends LeafExecNode {
    override def output: Seq[Attribute] = Nil
    override protected def doExecute(): RDD[InternalRow] =
      throw new UnsupportedOperationException("Not executable")
  }

  case class RestrictedLeafExec() extends TestLeafExec
  case class OtherLeafExec() extends TestLeafExec

  object RestrictingValidator extends Validator {
    val Reason = "RestrictedLeafExec is restricted by a test component"
    override def validate(plan: SparkPlan): Validator.OutCome = plan match {
      case _: RestrictedLeafExec => fail(Reason)
      case _ => pass()
    }
  }

  object RestrictingComponent extends Component {
    override def name(): String = "restricting-test-component"
    override def dependencies(): Seq[Class[_ <: Component]] =
      Seq(WithDummyBackend.DummyBackend.getClass)
    override def injectRules(injector: Injector): Unit = {}
    override def validators(conf: GlutenCoreConfig): Seq[Validator] = Seq(RestrictingValidator)
  }
}
