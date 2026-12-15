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

package org.apache.spark.sql.catalyst.optimizer

import org.apache.spark.{SparkConf, SparkEnv}
import org.apache.spark.internal.config
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils
import org.apache.spark.sql.internal.SQLConf

/**
 * Size policy of executor-side broadcast: which join sides may be broadcast through executors,
 * and which of those are worth it.
 */
object ExecutorSideBroadcast {

  // Same as UnifiedMemoryManager.RESERVED_SYSTEM_MEMORY_BYTES.
  private val RESERVED_MEMORY_BYTES = 300L * 1024 * 1024

  /**
   * The estimated size of the rows of `plan` in memory. The size of a completed shuffle is that
   * of its compressed blocks, so its row count times the estimated row size is used when larger.
   */
  def estimatedSize(plan: LogicalPlan): BigInt = {
    val stats = plan.stats
    stats.rowCount match {
      case Some(rows) if stats.isRuntime =>
        stats.sizeInBytes.max(rows * EstimationUtils.getSizePerRow(plan.output))
      case _ => stats.sizeInBytes
    }
  }

  /**
   * Execution and storage memory of one executor. Called on the driver (`onExecutor` false) it
   * is derived from the configured executor memory, or from this JVM in local mode.
   */
  def executorUnifiedMemory(sparkConf: SparkConf, onExecutor: Boolean): Long = {
    val local = sparkConf.getOption("spark.master")
      .exists(m => m == "local" || m.startsWith("local["))
    val heap = if (onExecutor || local) {
      Runtime.getRuntime.maxMemory
    } else {
      sparkConf.get(config.EXECUTOR_MEMORY) * 1024L * 1024L
    }
    (math.max(heap - RESERVED_MEMORY_BYTES, 0L) * sparkConf.get(config.MEMORY_FRACTION)).toLong
  }

  /** The largest relation an executor may hold, in bytes. */
  def maxRelationSize(conf: SQLConf, onExecutor: Boolean = false): Long = {
    val fraction = conf.getConf(SQLConf.EXECUTOR_SIDE_BROADCAST_MAX_RELATION_FRACTION)
    val byMemory = Option(SparkEnv.get).map { env =>
      (executorUnifiedMemory(env.conf, onExecutor) * fraction).toLong
    }.getOrElse(Long.MaxValue)
    math.min(byMemory, conf.maxBroadcastTableSizeInBytes)
  }

  /** The largest estimated relation that is planned as an executor-side broadcast. */
  def threshold(conf: SQLConf): Long =
    math.min(conf.getConf(SQLConf.EXECUTOR_SIDE_BROADCAST_THRESHOLD), maxRelationSize(conf))

  /** Build sides estimated at or below this size are broadcast through the driver. */
  def minSize(conf: SQLConf): Long =
    conf.getConf(SQLConf.EXECUTOR_SIDE_BROADCAST_MIN_SIZE)
      .getOrElse(math.max(conf.autoBroadcastJoinThreshold, 0L))

  // What a hash relation holds for every row besides the row itself: its key, its length and
  // the entries of the hash table. Relations measured at 60 to 100 bytes a row for narrow rows.
  private val RELATION_OVERHEAD_PER_ROW = 48

  /** The estimated number of rows of `plan`, derived from its size when it is not known. */
  def estimatedRows(plan: LogicalPlan): BigInt = {
    val stats = plan.stats
    stats.rowCount.getOrElse(stats.sizeInBytes / EstimationUtils.getSizePerRow(plan.output))
  }

  /** The estimated size in memory of a hash relation built from `plan`. */
  def estimatedRelationSize(plan: LogicalPlan): BigInt =
    estimatedSize(plan) + estimatedRows(plan) * RELATION_OVERHEAD_PER_ROW

  /** The estimated size in memory of a hash relation of `rows` rows taking `rowBytes` bytes. */
  def relationSize(rows: Long, rowBytes: Long): Long = rowBytes + rows * RELATION_OVERHEAD_PER_ROW

  /** Whether the rows of `plan` have been shuffled already, in adaptive execution. */
  private def alreadyShuffled(plan: LogicalPlan): Boolean = plan match {
    case p: Project => alreadyShuffled(p.child)
    case f: Filter => alreadyShuffled(f.child)
    case p => p.nodeName == "LogicalQueryStage" || p.stats.isRuntime
  }

  /**
   * Whether building a relation from `build` on every executor costs less than shuffling and
   * sorting `probe`. A relation is built by one thread per executor, whatever the size of the
   * cluster, while a shuffle and a sort use all of its cores: the build pays off only against a
   * streamed side many times its size, and never against one that has been shuffled already.
   */
  def worthBuilding(build: LogicalPlan, probe: LogicalPlan, conf: SQLConf): Boolean = {
    val ratio = conf.getConf(SQLConf.EXECUTOR_SIDE_BROADCAST_MIN_PROBE_ROWS_PER_BUILD_ROW)
    ratio <= 0 || (!alreadyShuffled(probe) &&
      BigDecimal(estimatedRows(probe)) >= BigDecimal(estimatedRows(build)) * ratio)
  }

  /**
   * Whether `build` is small enough to be the build side of an executor-side broadcast join
   * with `probe`, and worth building.
   */
  def canBroadcast(build: LogicalPlan, probe: LogicalPlan, conf: SQLConf): Boolean = {
    conf.getConf(SQLConf.EXECUTOR_SIDE_BROADCAST_ENABLED) && !build.isStreaming && {
      val size = estimatedRelationSize(build)
      size >= 0 && size <= threshold(conf)
    } && worthBuilding(build, probe, conf)
  }

  /** Whether a broadcast of `plan` for a hash join should be built by the executors. */
  def preferred(plan: LogicalPlan, conf: SQLConf): Boolean = {
    conf.getConf(SQLConf.EXECUTOR_SIDE_BROADCAST_ENABLED) && !plan.isStreaming &&
      estimatedSize(plan) > minSize(conf)
  }
}
