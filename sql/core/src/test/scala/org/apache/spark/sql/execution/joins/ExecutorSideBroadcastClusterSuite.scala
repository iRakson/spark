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

package org.apache.spark.sql.execution.joins

import org.apache.spark.internal.config.EXECUTOR_MEMORY
import org.apache.spark.sql.{DataFrame, QueryTest, SparkSession}
import org.apache.spark.sql.classic
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.exchange.{ExecutorBroadcastExchangeExec, ShuffleBackedBroadcast}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SQLTestUtils
import org.apache.spark.storage.BroadcastBlockId

/**
 * Executor-side broadcast with executors in other JVMs: the driver has no executor of its own, the
 * relations are built from shuffle blocks fetched over the network.
 */
class ExecutorSideBroadcastClusterSuite extends QueryTest with SQLTestUtils
  with AdaptiveSparkPlanHelper {

  protected var spark: classic.SparkSession = null

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark = SparkSession.builder()
      .master("local-cluster[2,2,512]")
      .config(EXECUTOR_MEMORY.key, "512m")
      .appName("executor-side-broadcast")
      .getOrCreate().asInstanceOf[classic.SparkSession]
  }

  override def afterAll(): Unit = {
    try {
      spark.stop()
      spark = null
    } finally {
      super.afterAll()
    }
  }

  private val onExecutors = Seq(
    SQLConf.EXECUTOR_SIDE_BROADCAST_ENABLED.key -> "true",
    SQLConf.EXECUTOR_SIDE_BROADCAST_MIN_SIZE.key -> "0",
    SQLConf.EXECUTOR_SIDE_BROADCAST_MIN_PROBE_ROWS_PER_BUILD_ROW.key -> "0",
    SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1")

  private def holders(broadcast: ShuffleBackedBroadcast[_]): Int = {
    spark.sparkContext.env.blockManager.master
      .getBlockStatus(BroadcastBlockId(broadcast.id, "relation"), askStorageEndpoints = true).size
  }

  Seq("true", "false").foreach { aqe =>
    test(s"join, dynamic pruning keys and cleanup on two executors (adaptive=$aqe)") {
      val s = spark
      import s.implicits._
      def big: DataFrame = s.range(0, 200000, 1, 8).select(($"id" % 5000).as("k"), $"id".as("v"))
      def small: DataFrame =
        s.range(0, 6000, 1, 3).select(($"id" % 3000).as("k"), ($"id" * 7).as("w"))
      def query: DataFrame = big.as("l").join(small.as("r"), $"l.k" === $"r.k")
        .groupBy(($"l.k" % 10).as("g")).agg(count("*").as("c"), sum($"v").as("sv"), sum($"w"))

      val expected = withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
        query.collect().toSeq
      }
      assert(expected.size == 10)

      withSQLConf((onExecutors :+ (SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe)): _*) {
        val df = query
        checkAnswer(df, expected)
        val exchanges = collectWithSubqueries(df.queryExecution.executedPlan) {
          case e: ExecutorBroadcastExchangeExec => e
        }
        assert(exchanges.size == 1)
        val exchange = exchanges.head
        assert(exchange.metrics("numOutputRows").value == 6000)
        val broadcast = exchange.executeBroadcast[HashedRelation]()
          .asInstanceOf[ShuffleBackedBroadcast[HashedRelation]]
        // the driver has no copy and every executor that ran the join built one
        assert(!broadcast.isStoredLocally)
        val built = holders(broadcast)
        assert(built >= 1 && built <= 2)
        assert(
          broadcast.relationInfo.relationClass == classOf[PartitionedHashedRelation].getName)
        assert(!broadcast.relationInfo.keyIsUnique)

        // a task on an executor reads values from the relation
        val keys = broadcast.runOnExecutor(spark.sparkContext)(_.keys().size)
        assert(keys == 3000)

        broadcast.destroy(blocking = true)
        assert(holders(broadcast) == 0)
      }
    }
  }
}
