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

import org.apache.gluten.component.Component
import org.apache.gluten.extension.injector.Injector

import org.apache.spark.sql.catalyst.expressions.{Abs, Lower, Upper}

import org.scalatest.funsuite.AnyFunSuite

class ExpressionExtensionSuite extends AnyFunSuite {
  import ExpressionExtensionSuite._

  private def withExtensions(body: => Unit): Unit = {
    ExpressionExtension.resetForTesting(Seq(new TestComponent))
    try {
      body
    } finally {
      ExpressionExtension.resetForTesting()
    }
  }

  test("orders component extensions before registered ones and ignores duplicates") {
    withExtensions {
      assert(ExpressionExtension.all == Seq(ComponentExtension))
      assert(ExpressionExtension.register(RegisteredExtension))
      assert(!ExpressionExtension.register(RegisteredExtension))
      assert(ExpressionExtension.all == Seq(ComponentExtension, RegisteredExtension))
    }
  }

  test("looks up converters by exact expression class, in extension order") {
    withExtensions {
      ExpressionExtension.register(RegisteredExtension)
      assert(
        ExpressionExtension.extensionsFor(classOf[Upper]) ==
          Seq(ComponentExtension, RegisteredExtension))
      assert(ExpressionExtension.extensionsFor(classOf[Lower]) == Seq(RegisteredExtension))
      assert(ExpressionExtension.extensionsFor(classOf[Abs]).isEmpty)
    }
  }

  test("an earlier extension's mapping of a class wins") {
    withExtensions {
      ExpressionExtension.register(RegisteredExtension)
      val mappings = ExpressionExtension.allExpressionMappings.map(s => (s.expClass, s.name)).toMap[
        Class[_],
        String]
      assert(mappings(classOf[Upper]) == "component_upper")
      assert(mappings(classOf[Lower]) == "registered_lower")
    }
  }
}

object ExpressionExtensionSuite {
  object ComponentExtension extends ExpressionExtension {
    override def expressionMappings: Seq[Sig] = Seq(Sig[Upper]("component_upper"))
    override def convertibleExpressionClasses: Set[Class[_]] = Set(classOf[Upper])
  }

  object RegisteredExtension extends ExpressionExtension {
    override def expressionMappings: Seq[Sig] =
      Seq(Sig[Upper]("registered_upper"), Sig[Lower]("registered_lower"))
    override def convertibleExpressionClasses: Set[Class[_]] = Set(classOf[Upper], classOf[Lower])
  }

  class TestComponent extends ExpressionExtensionComponent {
    override def name(): String = "expression-extension-test"
    override def dependencies(): Seq[Class[_ <: Component]] = Nil
    override def injectRules(injector: Injector): Unit = {}
    override def expressionExtensions(): Seq[ExpressionExtension] = Seq(ComponentExtension)
  }
}
