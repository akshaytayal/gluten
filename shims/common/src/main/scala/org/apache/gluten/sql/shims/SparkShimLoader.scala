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
import org.apache.spark.internal.Logging

import java.util.ServiceLoader

import scala.collection.JavaConverters._

object SparkShimLoader extends Logging {
  private var sparkShims: SparkShims = null
  private var sparkShimProviderClass: String = null

  def getSparkShims: SparkShims = {
    if (sparkShims == null) {
      val provider = getSparkShimProvider
      sparkShims = provider.createShim
    }
    sparkShims
  }

  def getSparkVersion: String = {
    SPARK_VERSION_SHORT
  }

  def setSparkShimProviderClass(providerClass: String): Unit = {
    sparkShimProviderClass = providerClass
  }

  private[shims] def loadSparkShimProvider(): SparkShimProvider = {
    // Match and load Shim provider for current Spark version.
    val sparkVersion = getSparkVersion
    logInfo(s"Loading Spark Shims for version: $sparkVersion")
    val shimProvider =
      selectSparkShimProvider(
        ServiceLoader.load(classOf[SparkShimProvider]).asScala.toSeq,
        sparkVersion)
    logInfo(s"Using Shim provider: $shimProvider")
    shimProvider
  }

  /**
   * Selects the provider to use among `providers` for `sparkVersion`: the matching provider with
   * the highest [[SparkShimProvider.priority]]. Fails if none matches, or if more than one matching
   * provider has that priority.
   */
  private[shims] def selectSparkShimProvider(
      providers: Seq[SparkShimProvider],
      sparkVersion: String): SparkShimProvider = {
    val matching = providers.filter(_.matches(sparkVersion))
    if (matching.isEmpty) {
      throw new IllegalStateException(s"No Spark Shim Provider found for $sparkVersion")
    }
    val highest = matching.map(_.priority).max
    val selected = matching.filter(_.priority == highest)
    if (selected.size > 1) {
      throw new IllegalStateException(
        s"More than one SparkShimProvider found with priority $highest: $selected")
    }
    val overridden = matching.filter(_.priority < highest)
    if (overridden.nonEmpty) {
      logInfo(
        s"SparkShimProvider ${selected.head} (priority $highest) overrides lower-priority " +
          s"providers: $overridden")
    }
    selected.head
  }

  private def getSparkShimProvider: SparkShimProvider = {
    if (sparkShimProviderClass != null) {
      logInfo(s"Using Spark Shim Provider specified by $sparkShimProviderClass. ")
      // scalastyle:off classforname
      val providerClass = Class.forName(sparkShimProviderClass)
      // scalastyle:on classforname
      val providerConstructor = providerClass.getConstructor()
      providerConstructor.newInstance().asInstanceOf[SparkShimProvider]
    } else {
      loadSparkShimProvider()
    }
  }
}
