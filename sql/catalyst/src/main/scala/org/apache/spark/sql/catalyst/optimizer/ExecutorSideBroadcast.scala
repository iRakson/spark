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
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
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

  /** The largest estimated build side that is planned as an executor-side broadcast. */
  def threshold(conf: SQLConf): Long =
    math.min(conf.getConf(SQLConf.EXECUTOR_SIDE_BROADCAST_THRESHOLD), maxRelationSize(conf))

  /** Build sides estimated at or below this size are broadcast through the driver. */
  def minSize(conf: SQLConf): Long =
    conf.getConf(SQLConf.EXECUTOR_SIDE_BROADCAST_MIN_SIZE)
      .getOrElse(math.max(conf.autoBroadcastJoinThreshold, 0L))

  /** Whether `plan` is small enough to be the build side of an executor-side broadcast join. */
  def canBroadcast(plan: LogicalPlan, conf: SQLConf): Boolean = {
    conf.getConf(SQLConf.EXECUTOR_SIDE_BROADCAST_ENABLED) && !plan.isStreaming && {
      val size = estimatedSize(plan)
      size >= 0 && size <= threshold(conf)
    }
  }

  /** Whether a broadcast of `plan` for a hash join should be built by the executors. */
  def preferred(plan: LogicalPlan, conf: SQLConf): Boolean = {
    conf.getConf(SQLConf.EXECUTOR_SIDE_BROADCAST_ENABLED) && !plan.isStreaming &&
      estimatedSize(plan) > minSize(conf)
  }
}
