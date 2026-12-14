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

package org.apache.spark.sql.catalyst.optimizer.joinReorder

import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions.AttributeMap
import org.apache.spark.sql.catalyst.optimizer._
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.logical.{Join, LeafNode, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.catalyst.statsEstimation.{StatsEstimationTestBase, StatsTestPlan}
import org.apache.spark.sql.internal.SQLConf

class DeferLookupJoinsSuite extends PlanTest with StatsEstimationTestBase {

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches =
      Batch("Operator Optimizations", FixedPoint(100),
        CombineFilters,
        PushPredicateThroughNonJoin,
        ReorderJoin,
        PushPredicateThroughJoin,
        ColumnPruning,
        CollapseProject) ::
      Batch("Join Reorder", FixedPoint(1),
        CostBasedJoinReorder) :: Nil
  }

  private val base = Seq(
    SQLConf.CBO_ENABLED.key -> "true",
    SQLConf.JOIN_REORDER_ENABLED.key -> "true")
  private val defer = base :+ (SQLConf.JOIN_REORDER_DEFER_LOOKUP_JOINS.key -> "true")

  // q29-like: two facts joined on a customer key, a filtered date dimension, and an item
  // dimension that only supplies a wide description.
  private val (f1k, f1d, f1i, f1v) = (attr("f1_k"), attr("f1_d"), attr("f1_i"), attr("f1_v"))
  private val (f2k, f2d) = (attr("f2_k"), attr("f2_d"))
  private val (dk, dy) = (attr("d_k"), attr("d_y"))
  private val (ik, idesc) = (attr("i_k"), attr("i_desc"))

  private val f1 = StatsTestPlan(Seq(f1k, f1d, f1i, f1v), 10000000, AttributeMap(Seq(
    f1k -> rangeColumnStat(100000, 0), f1d -> rangeColumnStat(1000, 0),
    f1i -> rangeColumnStat(1000, 0), f1v -> rangeColumnStat(1000, 0))),
    size = Some(10000000L * 40))
  private val f2 = StatsTestPlan(Seq(f2k, f2d), 1000000, AttributeMap(Seq(
    f2k -> rangeColumnStat(100000, 0), f2d -> rangeColumnStat(1000, 0))),
    size = Some(1000000L * 24))
  private val date = StatsTestPlan(Seq(dk, dy), 1000, AttributeMap(Seq(
    dk -> rangeColumnStat(1000, 0), dy -> rangeColumnStat(10, 0))), size = Some(1000L * 24))
  private def item(keys: Int) = StatsTestPlan(Seq(ik, idesc), 1000, AttributeMap(Seq(
    ik -> rangeColumnStat(keys, 0), idesc -> rangeColumnStat(1000, 0))),
    size = Some(1000L * 216))

  private def query(it: LogicalPlan, itemFilter: Boolean = false): LogicalPlan = {
    val joined = f1.join(f2).join(date).join(it).where(
      (f1k === f2k) && (f1d === dk) && (f1i === ik) && (dy === 3))
    (if (itemFilter) joined.where(idesc === 7) else joined).select(f1v, f2d, idesc)
  }

  private def optimize(plan: LogicalPlan, confs: Seq[(String, String)]): LogicalPlan = {
    var result: LogicalPlan = null
    withSQLConf(confs: _*) { result = Optimize.execute(plan.analyze) }
    result
  }

  private def leaves(plan: LogicalPlan): Set[LogicalPlan] = plan.collect {
    case l: LeafNode => l: LogicalPlan
  }.toSet

  /** The leaves on the other side of the join that brings in `it`. */
  private def joinedWith(plan: LogicalPlan, it: LogicalPlan): Set[LogicalPlan] = plan.collectFirst {
    case Join(l, r, _, _, _) if leaves(r) == Set(it) => leaves(l)
    case Join(l, r, _, _, _) if leaves(l) == Set(it) => leaves(r)
  }.getOrElse(fail(s"no join with the item relation:\n$plan"))

  test("joins an unfiltered dimension on its unique key above the reordered joins") {
    val it = item(keys = 1000)
    val optimized = optimize(query(it), defer)
    assert(joinedWith(optimized, it) == Set(f1, f2, date), optimized.treeString)
    assert(optimized.output.map(_.name) == Seq("f1_v", "f2_d", "i_desc"))
  }

  test("does not defer a dimension with a filter or joined on a non-unique key") {
    val filtered = item(keys = 1000)
    assert(joinedWith(optimize(query(filtered, itemFilter = true), defer), filtered) !=
      Set(f1, f2, date))
    val nonUnique = item(keys = 100)
    assert(optimize(query(nonUnique), defer) == optimize(query(nonUnique), base))
  }

  test("the minimum key ratio decides what is unique") {
    val it = item(keys = 950)
    assert(joinedWith(optimize(query(it), defer), it) == Set(f1, f2, date))
    val strict = defer :+ (SQLConf.JOIN_REORDER_LOOKUP_MIN_KEY_RATIO.key -> "0.99")
    assert(optimize(query(it), strict) == optimize(query(it), base))
  }

  test("no change when every item would be a lookup") {
    // a fact with only lookup dimensions: nothing left to reorder around them
    val it = item(keys = 1000)
    val plan = f1.join(it).join(date).where((f1i === ik) && (f1d === dk)).select(f1v, idesc)
    assert(optimize(plan, defer) == optimize(plan, base))
  }

}
