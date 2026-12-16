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

import org.apache.spark.{MapOutputTrackerMaster, SparkException}
import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.expressions.{DynamicPruningExpression, Literal}
import org.apache.spark.sql.execution.{InSubqueryExec, SparkPlan, SubqueryBroadcastExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeExec, BroadcastRelationInfo, ExecutorBroadcastExchangeExec, ReusedExchangeExec, ShuffleBackedBroadcast, ShuffleExchangeExec}
import org.apache.spark.sql.execution.metric.SQLShuffleWriteMetricsReporter
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class ExecutorSideBroadcastJoinSuite
  extends QueryTest with SharedSparkSession with AdaptiveSparkPlanHelper {

  import testImplicits._

  // No driver-side broadcast, and every build side is large enough for the executor-side one.
  private val onExecutors = Seq(
    SQLConf.EXECUTOR_SIDE_BROADCAST_ENABLED.key -> "true",
    SQLConf.EXECUTOR_SIDE_BROADCAST_MIN_SIZE.key -> "0",
    SQLConf.EXECUTOR_SIDE_BROADCAST_MIN_PROBE_ROWS_PER_BUILD_ROW.key -> "0",
    SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1")

  private def plan(df: DataFrame): SparkPlan = df.queryExecution.executedPlan

  private def executorExchanges(df: DataFrame): Seq[ExecutorBroadcastExchangeExec] =
    collectWithSubqueries(plan(df)) { case e: ExecutorBroadcastExchangeExec => e }

  private def driverExchanges(df: DataFrame): Seq[BroadcastExchangeExec] =
    collectWithSubqueries(plan(df)) { case e: BroadcastExchangeExec => e }

  private def broadcastJoins(df: DataFrame): Seq[BroadcastHashJoinExec] =
    collectWithSubqueries(plan(df)) { case j: BroadcastHashJoinExec => j }

  /** Runs `query` without and with executor-side broadcast and compares the rows. */
  private def checkSameAsWithout(extraConf: (String, String)*)(query: => DataFrame): DataFrame =
    checkSameAsWithout(expectExchange = true, extraConf: _*)(query)

  private def checkSameAsWithout(expectExchange: Boolean, extraConf: (String, String)*)(
      query: => DataFrame): DataFrame = {
    val expected = withSQLConf(
        (extraConf :+ (SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1")): _*) {
      val df = query
      val rows = df.collect().toSeq
      assert(executorExchanges(df).isEmpty)
      rows
    }
    withSQLConf((onExecutors ++ extraConf): _*) {
      val df = query
      checkAnswer(df, expected)
      if (expectExchange) {
        assert(executorExchanges(df).nonEmpty, s"no executor-side broadcast in\n${plan(df)}")
      }
      assert(driverExchanges(df).isEmpty)
      df
    }
  }

  private def big: DataFrame = spark.range(0, 20000).select(
    ($"id" % 700).as("k"), ($"id" % 7).cast("int").as("k2"), $"id".cast("string").as("s"),
    $"id".as("v"))

  // Keys 100 to 599, each three times.
  private def small: DataFrame = spark.range(0, 1500).select(
    ($"id" % 500 + 100).as("k"), ($"id" % 7).cast("int").as("k2"),
    ($"id" * 13 % 20000).cast("string").as("s"), ($"id" * 10).as("w"))

  // Keys 100 to 599, once.
  private def smallUnique: DataFrame =
    spark.range(100, 600).select($"id".as("k"), ($"id" * 3).as("w"))

  private val modes = for {
    aqe <- Seq("true", "false")
    codegen <- Seq("true", "false")
  } yield Seq(
    SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
    SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen)

  modes.foreach { mode =>
    val suffix = mode.map { case (k, v) => s"${k.split('.').takeRight(2).head}=$v" }.mkString(", ")

    test(s"join types and key types ($suffix)") {
      val l = big.as("l")
      val queries: Seq[(String, () => DataFrame)] = Seq(
        "inner, long key with duplicates" -> (() => l.join(small.as("r"), $"l.k" === $"r.k")),
        "inner, unique long key" -> (() => l.join(smallUnique.as("r"), $"l.k" === $"r.k")),
        "inner, two keys" ->
          (() => l.join(small.as("r"), $"l.k" === $"r.k" && $"l.k2" === $"r.k2")),
        "inner, string key" -> (() => l.join(small.as("r"), $"l.s" === $"r.s")),
        "inner with a condition" ->
          (() => l.join(small.as("r"), $"l.k" === $"r.k" && $"l.v" > $"r.w")),
        "left outer" -> (() => l.join(small.as("r"), $"l.k" === $"r.k", "left_outer")),
        "left outer, unique key" ->
          (() => l.join(smallUnique.as("r"), $"l.k" === $"r.k", "left_outer")),
        "right outer, build left" ->
          (() => small.as("r").join(l, $"l.k" === $"r.k", "right_outer")),
        "left semi" -> (() => l.join(small.as("r"), $"l.k" === $"r.k", "left_semi")),
        "left anti" -> (() => l.join(small.as("r"), $"l.k" === $"r.k", "left_anti")),
        "left anti with a condition" ->
          (() => l.join(small.as("r"), $"l.k" === $"r.k" && $"l.v" > $"r.w", "left_anti")),
        "aggregate above" -> (() => l.join(small.as("r"), $"l.k" === $"r.k")
          .groupBy($"r.k2").agg(count("*"), sum($"l.v"), sum($"r.w"))))
      queries.foreach { case (name, query) =>
        withClue(name) {
          val df = checkSameAsWithout(mode: _*)(query())
          assert(broadcastJoins(df).nonEmpty)
        }
      }
    }

    test(s"existence join and scalar subquery ($suffix)") {
      withTempView("l", "r") {
        big.createOrReplaceTempView("l")
        small.createOrReplaceTempView("r")
        checkSameAsWithout(mode: _*)(sql(
          "SELECT * FROM l WHERE EXISTS (SELECT 1 FROM r WHERE r.k = l.k) OR l.v < 50"))
        checkSameAsWithout(mode: _*)(sql(
          "SELECT l.k, count(*) FROM l JOIN r ON l.k = r.k " +
            "WHERE l.v > (SELECT avg(w) FROM r) GROUP BY l.k"))
      }
    }

    test(s"empty build side ($suffix)") {
      val l = big.as("l")
      // Adaptive execution replaces the join once it knows the build side is empty.
      val adaptive = mode.contains(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true")
      val empty = small.filter($"w" < 0).as("r")
      Seq("inner", "left_outer", "left_semi", "left_anti").foreach { joinType =>
        withClue(joinType) {
          val df = checkSameAsWithout(expectExchange = !adaptive, mode: _*)(
            l.join(empty, $"l.k" === $"r.k", joinType))
          if (joinType == "inner" || joinType == "left_semi") assert(df.collect().isEmpty)
        }
      }
      // no partitions at all
      val none = spark.emptyDataFrame.select(lit(1L).as("k"), lit(2L).as("w")).as("r")
      Seq("inner", "left_outer").foreach { joinType =>
        withClue(joinType) {
          checkSameAsWithout(expectExchange = false, mode: _*)(
            l.join(none, $"l.k" === $"r.k", joinType))
        }
      }
    }

    test(s"several joins in one stage and a reused exchange ($suffix)") {
      val l = big.as("l")
      val df = checkSameAsWithout(mode: _*) {
        l.join(small.as("a"), $"l.k" === $"a.k")
          .join(smallUnique.as("b"), $"l.k" === $"b.k")
          .join(small.as("c"), $"l.k" === $"c.k" && $"a.w" === $"c.w")
          .select($"l.v", $"a.w", $"b.w", $"c.s")
      }
      assert(broadcastJoins(df).size == 3)
      val reused = collectWithSubqueries(plan(df)) {
        case r @ ReusedExchangeExec(_, _: ExecutorBroadcastExchangeExec) => r
      }
      assert(executorExchanges(df).size + reused.size == 3)
    }
  }

  test("only build sides above the minimum size are built on executors") {
    val l = spark.range(0, 100000).select($"id".as("k"), $"id".as("v")).as("l")
    def r(rows: Int): DataFrame = spark.range(0, rows).select($"id".as("k")).as("r")
    def joined(rows: Int): DataFrame = l.join(r(rows), $"l.k" === $"r.k")

    // range(n) is estimated at 8 * n bytes, and its relation at 56 * n bytes
    withSQLConf(
        SQLConf.EXECUTOR_SIDE_BROADCAST_ENABLED.key -> "true",
        SQLConf.EXECUTOR_SIDE_BROADCAST_MIN_PROBE_ROWS_PER_BUILD_ROW.key -> "0",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "8000",
        SQLConf.EXECUTOR_SIDE_BROADCAST_THRESHOLD.key -> "560000") {
      // small enough for the driver
      val viaDriver = joined(500)
      checkAnswer(viaDriver.agg(count("*")), Row(500L))
      viaDriver.collect()
      assert(driverExchanges(viaDriver).size == 1 && executorExchanges(viaDriver).isEmpty)

      // too large for the driver, below the executor-side threshold
      val viaExecutors = joined(5000)
      assert(viaExecutors.collect().length == 5000)
      assert(executorExchanges(viaExecutors).size == 1 && driverExchanges(viaExecutors).isEmpty)

      // above both
      val shuffled = joined(50000)
      assert(shuffled.collect().length == 50000)
      assert(broadcastJoins(shuffled).isEmpty)

      // the minimum size can be set apart from the driver-side threshold
      withSQLConf(SQLConf.EXECUTOR_SIDE_BROADCAST_MIN_SIZE.key -> "1000") {
        val df = joined(500)
        assert(df.collect().length == 500)
        assert(executorExchanges(df).size == 1)
      }
    }

    // disabled: the larger threshold is not used
    withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "8000",
        SQLConf.EXECUTOR_SIDE_BROADCAST_THRESHOLD.key -> "560000") {
      val df = joined(5000)
      assert(df.collect().length == 5000)
      assert(broadcastJoins(df).isEmpty)
    }
  }

  test("a build side is broadcast only against a much larger streamed side") {
    val l = spark.range(0, 100000).select($"id".as("k"), $"id".as("v")).as("l")
    val r = spark.range(0, 5000).select($"id".as("k")).as("r")
    def joined: DataFrame = l.join(r, $"l.k" === $"r.k")
    val enabled = Seq(
      SQLConf.EXECUTOR_SIDE_BROADCAST_ENABLED.key -> "true",
      SQLConf.EXECUTOR_SIDE_BROADCAST_MIN_SIZE.key -> "0",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")

    // 20 streamed rows for every row broadcast: not enough by default
    withSQLConf(enabled: _*) {
      val df = joined
      assert(df.collect().length == 5000)
      assert(broadcastJoins(df).isEmpty)
    }
    withSQLConf((enabled :+
        (SQLConf.EXECUTOR_SIDE_BROADCAST_MIN_PROBE_ROWS_PER_BUILD_ROW.key -> "10")): _*) {
      val df = joined
      assert(df.collect().length == 5000)
      assert(executorExchanges(df).size == 1)
      // the larger side is never the one broadcast
      assert(executorExchanges(df).head.child.output.size == 1)
    }
    withSQLConf((enabled :+
        (SQLConf.EXECUTOR_SIDE_BROADCAST_MIN_PROBE_ROWS_PER_BUILD_ROW.key -> "21")): _*) {
      val df = joined
      assert(df.collect().length == 5000)
      assert(broadcastJoins(df).isEmpty)
    }
  }

  test("a join whose streamed side is shuffled already stays a sort-merge join") {
    val l = spark.range(0, 100000).select($"id".as("k"), ($"id" * 2).as("v")).as("l")
    // estimated at 800 KB when planned, 100 rows when run
    val r = spark.range(0, 100000).filter($"id" % 1000 === 0).select($"id".as("k")).as("r")
    withSQLConf(
        SQLConf.EXECUTOR_SIDE_BROADCAST_ENABLED.key -> "true",
        SQLConf.EXECUTOR_SIDE_BROADCAST_MIN_SIZE.key -> "0",
        SQLConf.EXECUTOR_SIDE_BROADCAST_MIN_PROBE_ROWS_PER_BUILD_ROW.key -> "1",
        SQLConf.EXECUTOR_SIDE_BROADCAST_THRESHOLD.key -> "20000",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      val df = l.join(r, $"l.k" === $"r.k")
      assert(df.collect().length == 100)
      assert(broadcastJoins(df).isEmpty)
      assert(collect(plan(df)) { case j: SortMergeJoinExec => j }.size == 1)
    }
  }

  test("the relation fraction of executor memory limits the threshold") {
    val l = spark.range(0, 100000).select($"id".as("k")).as("l")
    val r = spark.range(0, 5000).select($"id".as("k")).as("r")
    withSQLConf((onExecutors :+
        (SQLConf.EXECUTOR_SIDE_BROADCAST_MAX_RELATION_FRACTION.key -> "0.000001")): _*) {
      val df = l.join(r, $"l.k" === $"r.k")
      assert(df.collect().length == 5000)
      assert(broadcastJoins(df).isEmpty)

      // a hinted build side too large for the executors is broadcast by the driver, as it is
      // without executor-side broadcast
      val hinted = l.join(broadcast(r), $"l.k" === $"r.k")
      assert(hinted.collect().length == 5000)
      assert(executorExchanges(hinted).isEmpty && driverExchanges(hinted).nonEmpty)
    }
  }

  test("null-aware anti join, nested loop join and hinted small sides") {
    withTempView("l", "r") {
      big.createOrReplaceTempView("l")
      small.createOrReplaceTempView("r")
      withSQLConf(
          SQLConf.EXECUTOR_SIDE_BROADCAST_ENABLED.key -> "true",
          SQLConf.EXECUTOR_SIDE_BROADCAST_MIN_SIZE.key -> "0") {
        val notIn = sql("SELECT * FROM l WHERE l.k NOT IN (SELECT k FROM r)")
        assert(notIn.collect().length == big.filter($"k" < 100 || $"k" >= 600).count())
        assert(broadcastJoins(notIn).exists(_.isNullAwareAntiJoin))
        assert(executorExchanges(notIn).isEmpty)

        val nonEqui = sql("SELECT /*+ BROADCAST(r) */ count(*) FROM l JOIN r ON l.v < r.w")
        nonEqui.collect()
        assert(executorExchanges(nonEqui).isEmpty && driverExchanges(nonEqui).nonEmpty)
      }
    }
  }

  test("a sort-merge join changed to a broadcast join reads the shuffle that exists") {
    val l = spark.range(0, 100000).select($"id".as("k"), ($"id" * 2).as("v")).as("l")
    // estimated at 800 KB when planned, 100 rows when run
    def r: DataFrame =
      spark.range(0, 100000).filter($"id" % 1000 === 0).select($"id".as("k")).as("r")

    def run(reuse: Boolean): ExecutorBroadcastExchangeExec = {
      var exchange: ExecutorBroadcastExchangeExec = null
      withSQLConf((onExecutors ++ Seq(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
          SQLConf.EXECUTOR_SIDE_BROADCAST_THRESHOLD.key -> "20000",
          SQLConf.EXECUTOR_SIDE_BROADCAST_REUSE_SHUFFLE.key -> reuse.toString)): _*) {
        val df = l.join(r, $"l.k" === $"r.k")
        assert(collect(df.queryExecution.sparkPlan) { case j: SortMergeJoinExec => j }.size == 1)
        checkAnswer(df.agg(count("*"), sum($"v")), Row(100L, (0 until 100).map(_ * 2000L).sum))
        assert(df.collect().length == 100)
        assert(broadcastJoins(df).size == 1)
        val exchanges = executorExchanges(df)
        assert(exchanges.size == 1)
        exchange = exchanges.head
      }
      exchange
    }

    val written = SQLShuffleWriteMetricsReporter.SHUFFLE_RECORDS_WRITTEN
    val reused = run(reuse = true)
    assert(reused.metrics(written).value == 0)
    assert(reused.metrics("numOutputRows").value == 100)
    val rewritten = run(reuse = false)
    assert(rewritten.metrics(written).value == 100)
  }

  test("dynamic partition pruning reuses the executor-side broadcast") {
    withTable("ebj_fact", "ebj_dim") {
      spark.range(0, 20000).select($"id".as("v"), ($"id" % 50).as("p"))
        .write.partitionBy("p").saveAsTable("ebj_fact")
      spark.range(0, 50).select($"id".as("k"), ($"id" % 5).as("g")).write.saveAsTable("ebj_dim")
      Seq("true", "false").foreach { aqe =>
        withClue(s"adaptive=$aqe") {
          val df = checkSameAsWithout(
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
              SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
              SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "true",
              SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true") {
            sql("SELECT f.v, d.g FROM ebj_fact f JOIN ebj_dim d ON f.p = d.k WHERE d.g = 3")
          }
          val pruning = collectWithSubqueries(plan(df)) { case p => p }.flatMap(_.expressions)
            .flatMap(_.collect { case d: DynamicPruningExpression => d })
          assert(pruning.nonEmpty, plan(df))
          pruning.foreach {
            case DynamicPruningExpression(
                InSubqueryExec(_, s: SubqueryBroadcastExec, _, _, _, _)) =>
              // 10 of the 50 partitions
              assert(s.executeCollect().length == 10)
            case other => fail(s"not pruned through the broadcast: $other")
          }
          assert(!pruning.exists(_.child == Literal.TrueLiteral))
        }
      }
    }
  }

  test("lost shuffle output is computed again before the join runs") {
    withSQLConf((onExecutors :+ (SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")): _*) {
      val df = big.as("l").join(small.as("r"), $"l.k" === $"r.k")
        .groupBy($"r.k2").agg(count("*").as("c"), sum($"l.v").as("sv"))
      val exchange = executorExchanges(df).head
      val broadcast = exchange.executeBroadcast[HashedRelation]()
        .asInstanceOf[ShuffleBackedBroadcast[HashedRelation]]
      assert(broadcast.isStoredLocally)
      val expected = df.collect().toSeq
      assert(expected.nonEmpty)

      // The executor forgets the relation and the shuffle it was built from is gone.
      broadcast.evictLocal()
      assert(!broadcast.isStoredLocally)
      val shuffleId = broadcast.dependency.get.shuffleId
      val tracker = sparkContext.env.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
      tracker.unregisterAllMapAndMergeOutput(shuffleId)
      assert(tracker.getNumAvailableOutputs(shuffleId) == 0)

      checkAnswer(df, expected)
      assert(tracker.getNumAvailableOutputs(shuffleId) > 0)
      assert(broadcast.isStoredLocally)
    }
  }

  test("the relation is built once and removed with the broadcast") {
    withSQLConf((onExecutors :+ (SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")): _*) {
      val df = big.as("l").join(small.as("r"), $"l.k" === $"r.k")
      val exchange = executorExchanges(df).head
      assert(df.collect().length == 20000 / 700 * 1500 + (20000 % 700 - 100) * 3)
      val broadcast = exchange.executeBroadcast[HashedRelation]()
        .asInstanceOf[ShuffleBackedBroadcast[HashedRelation]]
      assert(broadcast.isStoredLocally)
      assert(exchange.metrics("numOutputRows").value == 1500)
      assert(exchange.metrics("dataSize").value > 0)
      // one relation per build partition
      assert(broadcast.relationInfo.relationClass == classOf[PartitionedHashedRelation].getName)
      assert(!broadcast.relationInfo.keyIsUnique)
      // the driver never reads the relation
      broadcast.evictLocal()
      intercept[SparkException](broadcast.value)

      // read from the shuffle again by the next query
      assert(df.collect().length == 20000 / 700 * 1500 + (20000 % 700 - 100) * 3)
      assert(broadcast.isStoredLocally)
      broadcast.destroy(blocking = true)
      assert(!broadcast.isStoredLocally)
    }
  }

  test("build partitions: one relation, or one per partition built in parallel") {
    def relationClass(df: DataFrame): String = {
      df.collect()
      executorExchanges(df).head.executeBroadcast[HashedRelation]()
        .asInstanceOf[ShuffleBackedBroadcast[HashedRelation]].relationInfo.relationClass
    }
    def joins: Seq[DataFrame] = Seq(
      // a long key, with duplicates and null keys
      big.as("l").join(small.as("r"), $"l.k" === $"r.k"),
      // a unique long key
      big.as("l").join(smallUnique.as("r"), $"l.k" === $"r.k", "left_outer"),
      // keys of two columns and of a string
      big.as("l").join(small.as("r"), $"l.k" === $"r.k" && $"l.k2" === $"r.k2"),
      big.as("l").join(small.as("r"), $"l.s" === $"r.s", "left_semi"),
      big.as("l").join(small.as("r"), $"l.s" === $"r.s", "left_anti"))
    val expected = withSQLConf(SQLConf.EXECUTOR_SIDE_BROADCAST_ENABLED.key -> "false") {
      joins.map(_.collect().toSeq)
    }
    Seq("1" -> 1, "3" -> 2, "16" -> 4, "64" -> 64).foreach { case (partitions, threads) =>
      withSQLConf((onExecutors ++ Seq(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.EXECUTOR_SIDE_BROADCAST_BUILD_PARTITIONS.key -> partitions,
          SQLConf.EXECUTOR_SIDE_BROADCAST_BUILD_THREADS.key -> threads.toString)): _*) {
        joins.zip(expected).foreach { case (df, rows) => checkAnswer(df, rows) }
        val classes = joins.take(2).map(relationClass)
        if (partitions == "1") {
          assert(classes.forall(_ == classOf[LongHashedRelation].getName))
        } else {
          assert(classes.forall(_ == classOf[PartitionedHashedRelation].getName))
        }
        // unique in every partition means unique
        val unique = executorExchanges(joins(1)).head
        unique.executeBroadcast[HashedRelation]()
        assert(BroadcastRelationInfo.of(unique.executeBroadcast[HashedRelation]()).keyIsUnique)
      }
    }
  }

  test("a shuffle exchange is not planned for the stream side") {
    withSQLConf(onExecutors: _*) {
      val df = big.as("l").join(small.as("r"), $"l.k" === $"r.k")
      df.collect()
      assert(collectWithSubqueries(plan(df)) { case s: ShuffleExchangeExec => s }.isEmpty)
    }
  }
}
