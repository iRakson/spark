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

import scala.collection.mutable

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Join, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.trees.TreePattern.{AGGREGATE, JOIN}
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, DoubleType, FloatType, NumericType}

/**
 * Eager aggregation: pushes a partial aggregate below an inner join, when statistics say it
 * shrinks the rows that reach the join.
 *
 * {{{
 *   Aggregate [g_s, g_o], [sum(x)]               Aggregate [g_s, g_o], [sum(px)]
 *   +- Join s.k = o.k                     =>      +- Join s.k = o.k
 *      :- s  (x, k, g_s)                             :- Aggregate [k, g_s], [k, g_s, sum(x) AS px]
 *      +- o  (k, g_o)                                :  +- s
 *                                                    +- o
 * }}}
 *
 * Applies to an [[Aggregate]], directly or through a projection of attributes, over an inner
 * equi- or theta-join with a condition, when:
 *  - every aggregate function is SUM, COUNT, MIN, MAX or AVG, not DISTINCT and without FILTER,
 *    and every one of them reads only one side `s` of the join (COUNT of literals reads none);
 *  - grouping expressions are attributes.
 * The partial aggregate groups `s` by its join-condition columns and its grouping columns, so
 * every joined row of the original plan corresponds to exactly one (partial row, other-side row)
 * pair: SUM and COUNT add up over the partial results, MIN and MAX are idempotent, and AVG is
 * rebuilt from a partial sum and count with AVG's own final expression (same type and rounding).
 *
 * Applied only when CBO statistics estimate that the partial aggregate keeps at most
 * `spark.sql.optimizer.eagerAggregation.maxReductionRatio` of `s`'s rows, and `s` has at least
 * `minInputRows` rows: an aggregate that does not reduce its input only adds a shuffle. The rule
 * recurses: a pushed partial aggregate over another join may be pushed again.
 *
 * With `spark.sql.optimizer.eagerAggregation.skipBroadcastJoins` (the default), joins whose other
 * side would be broadcast (by size or hint) are left alone: a broadcast join is pipelined with the
 * scan of `s` and the partial aggregate above it, so there is no shuffle below the join to shrink,
 * and a pushed aggregate would add one.
 */
object EagerAggregation extends Rule[LogicalPlan] with PredicateHelper with JoinSelectionHelper {

  /**
   * Set on a pushed partial aggregate: the grouping columns that are the equi-join keys of the
   * join above it. The planner shuffles the aggregate's input by these columns only, instead of
   * by all grouping columns, so the join above needs no second shuffle of the same rows.
   */
  val JOIN_KEYS: TreeNodeTag[Seq[Attribute]] = TreeNodeTag[Seq[Attribute]]("eagerAggJoinKeys")

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.getConf(SQLConf.EAGER_AGGREGATION_ENABLED)) {
      plan
    } else {
      plan.transformDownWithPruning(_.containsAllPatterns(AGGREGATE, JOIN)) {
        case agg: Aggregate => pushBelowJoin(agg).getOrElse(agg)
      }
    }
  }

  private def supported(ae: AggregateExpression): Boolean =
    ae.mode == Complete && !ae.isDistinct && ae.filter.isEmpty &&
      ae.aggregateFunction.deterministic && (ae.aggregateFunction match {
        case s: Sum => s.child.dataType.isInstanceOf[NumericType]
        case a: Average => a.child.dataType.isInstanceOf[NumericType]
        case _: Count | _: Min | _: Max => true
        case _ => false
      })

  /**
   * The partial aggregates that replace `ae` below the join, and the expression that combines
   * their results above it.
   */
  private def split(ae: AggregateExpression): (Seq[Alias], Expression) = {
    def combine(fn: AggregateFunction): Expression = fn.toAggregateExpression()
    ae.aggregateFunction match {
      case s: Sum =>
        val partial = Alias(s.toAggregateExpression(), "_eager_sum")()
        val combined = combine(s.copy(child = partial.toAttribute))
        (Seq(partial), if (combined.dataType == ae.dataType) combined else Cast(combined,
          ae.dataType, Option(conf.sessionLocalTimeZone)))
      case c: Count =>
        val partial = Alias(c.toAggregateExpression(), "_eager_count")()
        (Seq(partial), Coalesce(Seq(combine(Sum(partial.toAttribute)), Literal(0L))))
      case m: Min =>
        val partial = Alias(m.toAggregateExpression(), "_eager_min")()
        (Seq(partial), combine(Min(partial.toAttribute)))
      case m: Max =>
        val partial = Alias(m.toAggregateExpression(), "_eager_max")()
        (Seq(partial), combine(Max(partial.toAttribute)))
      case a: Average =>
        val sum = Alias(
          Sum(Cast(a.child, a.sumDataType)).toAggregateExpression(), "_eager_avg_sum")()
        val count = Alias(Count(a.child).toAggregateExpression(), "_eager_avg_count")()
        val totalSum = Coalesce(Seq(
          Cast(combine(Sum(sum.toAttribute)), a.sumDataType,
            Option(conf.sessionLocalTimeZone)),
          Literal.default(a.sumDataType)))
        val totalCount = Coalesce(Seq(combine(Sum(count.toAttribute)), Literal(0L)))
        val result = a.evaluateExpression.transform {
          case r: AttributeReference if r.semanticEquals(a.sum) => totalSum
          case r: AttributeReference if r.semanticEquals(a.count) => totalCount
        }
        (Seq(sum, count), result)
    }
  }

  /** Whether values of `dataType` that fall in one group are always the same value. */
  private def groupsIdenticalValues(dataType: DataType): Boolean =
    UnsafeRowUtils.isBinaryStable(dataType) &&
      !dataType.existsRecursively(t => t == FloatType || t == DoubleType)

  private def pushBelowJoin(agg: Aggregate): Option[Aggregate] = {
    // A streaming aggregate keeps state: splitting it in two is a different, unsupported query.
    if (agg.isStreaming || agg.groupingExpressions.isEmpty ||
        !agg.groupingExpressions.forall(_.isInstanceOf[Attribute])) {
      return None
    }
    val (projection, join) = agg.child match {
      case j: Join => (None, j)
      case Project(list, j: Join) if list.forall(_.isInstanceOf[Attribute]) =>
        (Some(list.map(_.toAttribute)), j)
      case _ => return None
    }
    // The partial aggregate changes how many rows the condition is evaluated on.
    if (join.joinType != Inner || !join.condition.exists(_.deterministic)) return None

    val aggregates = agg.aggregateExpressions.flatMap(_.collect {
      case ae: AggregateExpression => ae
    })
    if (aggregates.isEmpty || !aggregates.forall(supported)) return None

    val inputs = AttributeSet(aggregates.flatMap(_.references))
    val candidates = Seq(join.left, join.right).filter(s => inputs.subsetOf(s.outputSet))
    // With only COUNT(*)-like aggregates both sides qualify: reduce the larger one.
    val side = candidates.sortBy(s => -s.stats.rowCount.getOrElse(BigInt(0))).headOption
    if (side.isEmpty) return None
    val s = side.get
    val other = if (s eq join.left) join.right else join.left
    if (conf.getConf(SQLConf.EAGER_AGGREGATION_SKIP_BROADCAST_JOINS) &&
        (hintToBroadcastLeft(join.hint) || hintToBroadcastRight(join.hint) ||
          canBroadcastHashJoinBySize(other, s, conf))) {
      return None
    }

    val grouping = agg.groupingExpressions.map(_.asInstanceOf[Attribute])
    val keySet = AttributeSet(grouping.filter(s.outputSet.contains)) ++
      join.condition.get.references.filter(s.outputSet.contains)
    val keys = s.output.filter(keySet.contains)
    if (keys.isEmpty) return None
    // Grouping merges values that are equal but not identical (0.0 and -0.0, strings under a
    // case-insensitive collation) and keeps one of them. The join condition could tell them
    // apart, e.g. through a cast to string, and then match a different number of rows.
    val conditionKeys = join.condition.get.references.filter(s.outputSet.contains)
    if (conditionKeys.exists(a => !groupsIdenticalValues(a.dataType))) return None

    val rewrites = mutable.LinkedHashMap[Expression, (Seq[Alias], Expression)]()
    aggregates.foreach { ae =>
      if (!rewrites.contains(ae.canonicalized)) rewrites(ae.canonicalized) = split(ae)
    }
    val partialResults = rewrites.values.flatMap(_._1).toSeq
    val partial = Aggregate(keys, keys ++ partialResults, s)
    // The equi-join keys on this side, when they are plain columns and not all of the keys.
    join match {
      case ExtractEquiJoinKeys(_, leftKeys, rightKeys, _, _, _, _, _) =>
        val sideKeys = if (s eq join.left) leftKeys else rightKeys
        val sideAttrs = sideKeys.collect { case a: Attribute if keySet.contains(a) => a }.distinct
        if (sideAttrs.nonEmpty && sideAttrs.size == sideKeys.distinct.size &&
            sideAttrs.size < keys.size) {
          partial.setTagValue(JOIN_KEYS, sideAttrs)
        }
      case _ =>
    }

    // The gate: estimated rows of the partial aggregate against its input.
    val inputRows = s.stats.rowCount
    val outputRows = partial.stats.rowCount
    if (inputRows.isEmpty || outputRows.isEmpty) return None
    val ratio = conf.getConf(SQLConf.EAGER_AGGREGATION_MAX_REDUCTION_RATIO)
    if (inputRows.get < conf.getConf(SQLConf.EAGER_AGGREGATION_MIN_INPUT_ROWS) ||
        BigDecimal(outputRows.get) > BigDecimal(inputRows.get) * ratio) {
      return None
    }
    logInfo(s"Eager aggregation: pushing a partial aggregate on " +
      s"[${keys.map(_.name).mkString(", ")}] below an inner join; estimated rows " +
      s"${inputRows.get} -> ${outputRows.get}")

    val newJoin =
      if (s eq join.left) join.copy(left = partial) else join.copy(right = partial)
    val newChild = projection match {
      case None => newJoin
      case Some(list) =>
        Project(list.filter(a => !s.outputSet.contains(a) || keySet.contains(a)) ++
          partialResults.map(_.toAttribute), newJoin)
    }
    val newAggregateExpressions = agg.aggregateExpressions.map(_.transformDown {
      case ae: AggregateExpression if rewrites.contains(ae.canonicalized) =>
        rewrites(ae.canonicalized)._2
    }.asInstanceOf[NamedExpression])
    Some(agg.copy(aggregateExpressions = newAggregateExpressions, child = newChild))
  }
}
