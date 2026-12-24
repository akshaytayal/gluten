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

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression}

/**
 * Extends Gluten's expression conversion without changes to [[ExpressionConverter]],
 * [[ExpressionMappings]] or a backend's `SparkPlanExecApi`. An extension can map more Spark
 * expression classes to native function names, and take over the conversion of chosen expression
 * classes from Gluten's built-in conversion.
 *
 * An extension is contributed by an [[ExpressionExtensionComponent]], or registered at runtime with
 * [[ExpressionExtension.register]], e.g. for an extension class named in a configuration.
 *
 * Precedence: the backend's `SparkPlanExecApi.extraExpressionMappings` and
 * `extraExpressionConverter` come first, then the extensions, then Gluten's built-in mappings and
 * conversion. An expression is converted as follows:
 *
 *   1. It must be mapped to a native function name, by any of these mappings, and pass the
 *      backend's validation. The expression blacklist applies to all mappings.
 *   1. The backend's `extraExpressionConverter` may convert it.
 *   1. If not, the extensions that list its class in [[convertibleExpressionClasses]] are asked to
 *      [[convert]] it, in extension order. The first that returns a transformer wins.
 *   1. If none does, Gluten's built-in conversion converts it.
 *
 * Extensions are ordered by their components' order in [[Component.sorted]], then by registration
 * order. If two extensions map the same class to different names, the earlier one's name is used.
 *
 * Implementations are shared by all queries, so they must be thread-safe.
 */
trait ExpressionExtension {

  /**
   * Mappings of Spark expression classes to native function names. Evaluated whenever Gluten
   * resolves its expression mappings, so it may depend on configuration but should be cheap.
   */
  def expressionMappings: Seq[Sig] = Seq.empty

  /**
   * The expression classes [[convert]] is asked about. Matched against the exact runtime class of
   * an expression, so subclasses must be listed separately. Read once, when the extensions are
   * first used.
   */
  def convertibleExpressionClasses: Set[Class[_]] = Set.empty

  /**
   * Converts `expr`, an instance of one of [[convertibleExpressionClasses]]. Returns None to leave
   * it to the next extension and then to Gluten's built-in conversion. Throws a
   * [[org.apache.gluten.exception.GlutenNotSupportException]] to make it fall back to Spark.
   */
  def convert(
      expr: Expression,
      context: ExpressionExtension.ConversionContext): Option[ExpressionTransformer] = None
}

/** A [[Component]] that contributes [[ExpressionExtension]]s. */
trait ExpressionExtensionComponent extends Component {
  def expressionExtensions(): Seq[ExpressionExtension]
}

object ExpressionExtension extends Logging {

  /** What [[ExpressionExtension.convert]] is given to convert an expression. */
  trait ConversionContext {

    /** The native function name the expression is mapped to. */
    def substraitExprName: String

    /** The input attributes the expression is bound to. */
    def attributeSeq: Seq[Attribute]

    /** Converts a child of the expression as [[ExpressionConverter]] does, extensions included. */
    def convertChild(child: Expression): ExpressionTransformer

    /**
     * Converts the expression as if this extension returned None: with the extensions after it,
     * then with Gluten's built-in conversion. Lets an extension wrap or adjust that result instead
     * of repeating its conversion.
     */
    def convertNext(): ExpressionTransformer
  }

  private case class Registry(
      all: Seq[ExpressionExtension],
      byClass: Map[Class[_], List[ExpressionExtension]])

  @volatile private var components: () => Seq[Component] = () => Component.sorted()
  @volatile private var registered: Seq[ExpressionExtension] = Seq.empty
  // Built on first use, since components are only known once Gluten has loaded them. Like other
  // values derived from Component.sorted, it does not see components registered after that.
  @volatile private var registry: Registry = _

  /**
   * Registers `extension` after the extensions of components and the ones registered earlier.
   * Returns false, and ignores `extension`, if an extension of its class is already registered.
   */
  def register(extension: ExpressionExtension): Boolean = synchronized {
    if (registered.exists(_.getClass == extension.getClass)) {
      logWarning(s"${extension.getClass.getName} is already registered. Ignoring it.")
      false
    } else {
      registered = registered :+ extension
      registry = null
      true
    }
  }

  /** All extensions, in order. */
  def all: Seq[ExpressionExtension] = current.all

  /** The extensions that convert expressions of class `clazz`, in order. */
  private[gluten] def extensionsFor(clazz: Class[_]): List[ExpressionExtension] =
    current.byClass.getOrElse(clazz, Nil)

  /** The extensions' mappings, ordered so that a map built from them keeps the earlier ones. */
  private[gluten] def allExpressionMappings: Seq[Sig] = {
    val extensions = all
    if (extensions.isEmpty) Nil else extensions.reverse.flatMap(_.expressionMappings)
  }

  private def current: Registry = {
    val r = registry
    if (r != null) r else build()
  }

  private def build(): Registry = synchronized {
    if (registry == null) {
      val fromComponents = components().flatMap {
        case c: ExpressionExtensionComponent => c.expressionExtensions()
        case _ => Nil
      }
      val all = fromComponents ++ registered
      val byClass = all.foldLeft(Map.empty[Class[_], List[ExpressionExtension]]) {
        (acc, extension) =>
          extension.convertibleExpressionClasses.foldLeft(acc) {
            (map, clazz) => map.updated(clazz, map.getOrElse(clazz, Nil) :+ extension)
          }
      }
      if (all.nonEmpty) {
        logInfo(s"Expression extensions: ${all.map(_.getClass.getName).mkString(", ")}")
      }
      registry = Registry(all, byClass)
    }
    registry
  }

  /**
   * Visible for testing. Drops the registered extensions, and from now on takes the components'
   * extensions from `components`.
   */
  private[gluten] def resetForTesting(components: => Seq[Component] = Component.sorted()): Unit =
    synchronized {
      this.components = () => components
      registered = Seq.empty
      registry = null
    }
}
