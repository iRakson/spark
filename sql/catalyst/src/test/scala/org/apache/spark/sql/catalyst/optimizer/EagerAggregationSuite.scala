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

import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeMap}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Count, Max, Min, Sum}
import org.apache.spark.sql.catalyst.plans.{Inner, LeftOuter, PlanTest}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, BROADCAST, HintInfo, Join, JoinHint,
  LogicalPlan}
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.catalyst.statsEstimation.{StatsEstimationTestBase, StatsTestPlan}
import org.apache.spark.sql.internal.SQLConf

class EagerAggregationSuite extends PlanTest with StatsEstimationTestBase {

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches = Batch("Eager Aggregation", Once, EagerAggregation) :: Nil
  }

  private val enabled = Seq(
    SQLConf.CBO_ENABLED.key -> "true",
    SQLConf.EAGER_AGGREGATION_ENABLED.key -> "true",
    SQLConf.EAGER_AGGREGATION_MIN_INPUT_ROWS.key -> "0")

  // fact: 10M rows over 1000 keys; dim: 1000 keys, 10 groups; dim2: 100 keys
  private val fk = attr("f_k")
  private val fk2 = attr("f_k2")
  private val fx = attr("f_x")
  private val dk = attr("d_k")
  private val dg = attr("d_g")
  private val ek = attr("e_k")
  private val eg = attr("e_g")

  private def fact(keys: Int = 1000) = StatsTestPlan(
    outputList = Seq(fk, fk2, fx),
    rowCount = 10000000,
    attributeStats = AttributeMap(Seq(
      fk -> rangeColumnStat(keys, 0),
      fk2 -> rangeColumnStat(100, 0),
      fx -> rangeColumnStat(5000, 0))))

  private val dim = StatsTestPlan(
    outputList = Seq(dk, dg),
    rowCount = 1000,
    attributeStats = AttributeMap(Seq(
      dk -> rangeColumnStat(1000, 0),
      dg -> rangeColumnStat(10, 0))))

  private val dim2 = StatsTestPlan(
    outputList = Seq(ek, eg),
    rowCount = 100,
    attributeStats = AttributeMap(Seq(ek -> rangeColumnStat(100, 0), eg -> rangeColumnStat(5, 0))))

  private def optimize(plan: LogicalPlan, confs: Seq[(String, String)] = enabled): LogicalPlan = {
    var result: LogicalPlan = null
    withSQLConf(confs: _*) { result = Optimize.execute(plan.analyze) }
    result
  }

  /** The aggregates directly below a join in `plan`. */
  private def pushed(plan: LogicalPlan): Seq[Aggregate] = plan.collect {
    case j: Join => Seq(j.left, j.right).collect { case a: Aggregate => a }
  }.flatten

  test("pushes a partial aggregate below an inner join when it reduces the fact side") {
    val query = fact().join(dim, Inner, Some(fk === dk))
      .groupBy(dg)(dg, sum(fx).as("s"), count(fx).as("c"), min(fx).as("lo"), max(fx).as("hi"),
        avg(fx).as("a"))
    val optimized = optimize(query)
    val partial = pushed(optimized)
    assert(partial.size == 1, optimized.treeString)
    assert(partial.head.groupingExpressions.map(_.asInstanceOf[Attribute].name) == Seq("f_k"))
    val functions = partial.head.aggregateExpressions.flatMap(_.collect {
      case ae: AggregateExpression => ae.aggregateFunction.getClass.getSimpleName
    })
    // sum, count, min, max, and avg as a sum and a count
    assert(functions.sorted == Seq("Count", "Count", "Max", "Min", "Sum", "Sum"))
    // The final aggregate keeps the output schema.
    assert(optimized.schema == query.analyze.schema)
  }

  test("groups the partial aggregate by the fact side's grouping columns too") {
    val query = fact().join(dim, Inner, Some(fk === dk))
      .groupBy(dg, fk2)(dg, fk2, sum(fx).as("s"))
    val partial = pushed(optimize(query))
    assert(partial.size == 1)
    assert(partial.head.groupingExpressions.map(_.asInstanceOf[Attribute].name).toSet ==
      Set("f_k", "f_k2"))
  }

  test("does not push when the partial aggregate would not reduce enough") {
    // 10M keys over 10M rows: the partial aggregate keeps every row.
    val query = fact(keys = 10000000).join(dim, Inner, Some(fk === dk))
      .groupBy(dg)(dg, sum(fx).as("s"))
    assert(pushed(optimize(query)).isEmpty)
  }

  test("does not push below the minimum input size, without CBO, or when disabled") {
    val query = fact().join(dim, Inner, Some(fk === dk)).groupBy(dg)(dg, sum(fx).as("s"))
    assert(pushed(optimize(query,
      enabled :+ (SQLConf.EAGER_AGGREGATION_MIN_INPUT_ROWS.key -> "100000000"))).isEmpty)
    assert(pushed(optimize(query, enabled :+ (SQLConf.CBO_ENABLED.key -> "false"))).isEmpty)
    assert(pushed(optimize(query,
      enabled :+ (SQLConf.EAGER_AGGREGATION_ENABLED.key -> "false"))).isEmpty)
  }

  test("does not push unsupported aggregates or joins") {
    val join = fact().join(dim, Inner, Some(fk === dk))
    // reads both sides
    assert(pushed(optimize(join.groupBy(dg)(dg, sum(fx + dk).as("s")))).isEmpty)
    // DISTINCT
    assert(pushed(optimize(join.groupBy(dg)(dg, countDistinct(fx).as("c")))).isEmpty)
    // outer join
    assert(pushed(optimize(fact().join(dim, LeftOuter, Some(fk === dk))
      .groupBy(dg)(dg, sum(fx).as("s")))).isEmpty)
    // global aggregate
    assert(pushed(optimize(join.groupBy()(sum(fx).as("s")))).isEmpty)
  }

  test("pushes through a chain of joins") {
    val query = fact().join(dim, Inner, Some(fk === dk)).join(dim2, Inner, Some(fk2 === ek))
      .groupBy(dg, eg)(dg, eg, sum(fx).as("s"), count(1).as("n"))
    val optimized = optimize(query)
    // below the top join (fact x dim grouped by f_k2, d_g), and again below the inner join
    // (fact grouped by f_k, f_k2)
    assert(pushed(optimized).size == 2, optimized.treeString)
    assert(optimized.schema == query.analyze.schema)
  }

  test("the rule is idempotent") {
    val query = fact().join(dim, Inner, Some(fk === dk)).groupBy(dg)(dg, sum(fx).as("s"))
    withSQLConf(enabled: _*) {
      val once = Optimize.execute(query.analyze)
      comparePlans(Optimize.execute(once), once, checkAnalysis = false)
    }
  }

  test("all supported functions are recognized") {
    // guards the list in the rule's doc against drift
    Seq(Sum(fx), Count(fx), Min(fx), Max(fx), Average(fx)).foreach { f =>
      val query = fact().join(dim, Inner, Some(fk === dk))
        .groupBy(dg)(dg, f.toAggregateExpression().as("r"))
      assert(pushed(optimize(query)).size == 1, f)
    }
  }

  test("does not push below a join whose other side is broadcast") {
    val smallDim = StatsTestPlan(
      outputList = Seq(dk, dg),
      rowCount = 1000,
      attributeStats = AttributeMap(Seq(
        dk -> rangeColumnStat(1000, 0),
        dg -> rangeColumnStat(10, 0))),
      size = Some(16000))
    val query = fact().join(smallDim, Inner, Some(fk === dk)).groupBy(dg)(dg, sum(fx).as("s"))
    // by size
    assert(pushed(optimize(query)).isEmpty)
    assert(pushed(optimize(query,
      enabled :+ (SQLConf.EAGER_AGGREGATION_SKIP_BROADCAST_JOINS.key -> "false"))).size == 1)
    // by hint, although the dimension is too big to broadcast by size
    val hinted = Join(fact(), dim, Inner, Some(fk === dk),
      JoinHint(None, Some(HintInfo(strategy = Some(BROADCAST))))).groupBy(dg)(dg, sum(fx).as("s"))
    assert(pushed(optimize(hinted)).isEmpty)
    assert(pushed(optimize(query, enabled :+
      (SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1"))).size == 1)
  }
}
