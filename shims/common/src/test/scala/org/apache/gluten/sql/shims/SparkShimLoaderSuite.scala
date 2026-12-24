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
package org.apache.gluten.sql.shims

import org.apache.spark.SPARK_VERSION_SHORT

import org.scalatest.funsuite.AnyFunSuite

class SparkShimLoaderSuite extends AnyFunSuite {
  import SparkShimLoaderSuite._

  private val version = SparkShimLoader.getSparkVersion

  test("selects the only matching provider, with the default priority") {
    val provider = new DefaultPriorityTestProvider()
    val other = new FixedProvider("other-version", matchesVersion = false, priority = 0)
    assert(SparkShimLoader.selectSparkShimProvider(Seq(other, provider), version) eq provider)
  }

  test("selects the matching provider with the highest priority") {
    val builtIn = new FixedProvider("built-in", matchesVersion = true, priority = 0)
    val distribution = new FixedProvider("distribution", matchesVersion = true, priority = 10)
    Seq(Seq(builtIn, distribution), Seq(distribution, builtIn)).foreach {
      providers =>
        assert(SparkShimLoader.selectSparkShimProvider(providers, version) eq distribution)
    }
  }

  test("ignores a higher-priority provider that does not match the Spark version") {
    val builtIn = new FixedProvider("built-in", matchesVersion = true, priority = 0)
    val otherVersion = new FixedProvider("other-version", matchesVersion = false, priority = 10)
    assert(SparkShimLoader.selectSparkShimProvider(Seq(otherVersion, builtIn), version) eq builtIn)
  }

  test("rejects matching providers that share the highest priority") {
    val defaults = intercept[IllegalStateException] {
      SparkShimLoader.selectSparkShimProvider(
        Seq(new DefaultPriorityTestProvider(), new DefaultPriorityTestProvider()),
        version)
    }
    assert(defaults.getMessage.contains("More than one SparkShimProvider found with priority 0"))
    val higher = intercept[IllegalStateException] {
      SparkShimLoader.selectSparkShimProvider(
        Seq(
          new FixedProvider("low", matchesVersion = true, priority = 0),
          new FixedProvider("a", matchesVersion = true, priority = 5),
          new FixedProvider("b", matchesVersion = true, priority = 5)
        ),
        version
      )
    }
    assert(higher.getMessage.contains("More than one SparkShimProvider found with priority 5"))
  }

  test("rejects when no provider matches the Spark version") {
    val error = intercept[IllegalStateException] {
      SparkShimLoader.selectSparkShimProvider(
        Seq(new FixedProvider("other-version", matchesVersion = false, priority = 0)),
        version)
    }
    assert(error.getMessage.contains(s"No Spark Shim Provider found for $version"))
  }

  test("ServiceLoader discovery prefers the registered higher-priority provider") {
    // src/test/resources/META-INF/services registers both test providers, which match the running
    // Spark version.
    assert(SparkShimLoader.loadSparkShimProvider().isInstanceOf[HigherPriorityTestProvider])
  }
}

object SparkShimLoaderSuite {

  /**
   * Matches the running Spark version. The default `matches` needs the Gluten build info, which
   * this module's tests do not have.
   */
  abstract class TestProvider extends SparkShimProvider {
    override def matches(version: String): Boolean = version == SPARK_VERSION_SHORT
    override def createShim: SparkShims =
      throw new UnsupportedOperationException(s"$this does not create shims")
  }

  class FixedProvider(name: String, matchesVersion: Boolean, override val priority: Int)
    extends TestProvider {
    override def matches(version: String): Boolean = matchesVersion
    override def toString: String = name
  }
}

class DefaultPriorityTestProvider extends SparkShimLoaderSuite.TestProvider

class HigherPriorityTestProvider extends SparkShimLoaderSuite.TestProvider {
  override def priority: Int = 10
}
