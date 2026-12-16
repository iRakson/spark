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
import org.apache.spark.sql.catalyst.expressions.aggregate.{Max, Min}
import org.apache.spark.sql.catalyst.plans.{Inner, LeftAnti, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.LEFT_SEMI_OR_ANTI_JOIN
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

/**
 * Replaces a self-join that only tests whether a key has two rows with different values of a
 * column by an aggregate over one scan of the table.
 *
 * {{{
 *   SELECT ... FROM orders o
 *   WHERE o.order_number IN (
 *     SELECT s1.order_number FROM sales s1, sales s2
 *     WHERE s1.order_number = s2.order_number AND s1.warehouse <> s2.warehouse)
 * }}}
 *
 * The subquery joins every row of an order with every other row of it, to tell which orders were
 * shipped from more than one warehouse. An order qualifies exactly when the smallest and the
 * largest warehouse of its rows differ, so the join becomes
 *
 * {{{
 *   SELECT order_number FROM sales WHERE order_number IS NOT NULL
 *   GROUP BY order_number HAVING min(warehouse) <> max(warehouse)
 * }}}
 *
 * This returns each qualifying key once where the join returns it once per pair of rows, so the
 * rewrite is limited to places where the number of copies of a row cannot be observed: the right
 * side of a left semi or left anti join, down through projections, filters and inner joins.
 *
 * In such a place, an inner join is removed when
 *  - one of its sides, B, is a table with at most column pruning and filters on it;
 *  - the same table A (the same result as B) is somewhere on the other side;
 *  - the join condition is `B.k = A.k` for one or more columns, where the other side may give a
 *    column it has already made equal to `A.k`, and `B.c <> A.c` for exactly one column;
 *  - A has no other columns, and `c` is not used anywhere else.
 * A is then replaced by the aggregate above.
 */
object RewriteSelfJoinExistence extends Rule[LogicalPlan] with PredicateHelper {

  // Each rewrite removes one join; this only bounds the work on a malformed plan.
  private val MAX_REWRITES_PER_REGION = 16

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.getConf(SQLConf.REWRITE_SELF_JOIN_EXISTENCE_ENABLED)) {
      plan
    } else {
      plan.transformUpWithPruning(_.containsPattern(LEFT_SEMI_OR_ANTI_JOIN)) {
        case j @ Join(_, right, LeftSemi | LeftAnti, condition, _) =>
          val usedAbove = condition.map(_.references).getOrElse(AttributeSet.empty)
          var current = right
          var rewrites = 0
          var next = rewriteOnce(current, usedAbove)
          while (next.isDefined && rewrites < MAX_REWRITES_PER_REGION) {
            current = next.get
            rewrites += 1
            next = rewriteOnce(current, usedAbove)
          }
          if (rewrites > 0) j.copy(right = prune(current, usedAbove)) else j
      }
    }
  }

  // The rewrite leaves columns that nothing uses any more. The batch of this rule changes nothing
  // in a plan the rule does not apply to, so they are removed here and not by rules of the batch.
  private def prune(plan: LogicalPlan, usedAbove: AttributeSet): LogicalPlan = {
    val needed = plan.output.filter(usedAbove.contains)
    if (needed.isEmpty) {
      plan
    } else {
      var current: LogicalPlan = Project(needed, plan)
      var changed = true
      var rounds = 0
      while (changed && rounds < 10) {
        val next = RemoveNoopOperators(CollapseProject(ColumnPruning(current)))
        changed = !next.fastEquals(current)
        current = next
        rounds += 1
      }
      current
    }
  }

  /** A table with at most column pruning and filters on it. */
  private def isTable(plan: LogicalPlan): Boolean = plan match {
    case _: LeafNode => true
    case Project(projectList, child) => projectList.forall(_.isInstanceOf[Attribute]) &&
      isTable(child)
    case Filter(condition, child) => condition.deterministic && isTable(child)
    case _ => false
  }

  /**
   * What a subtree is made of, as far as copies of rows do not matter: its tables, its inner
   * joins, the pairs of columns it makes equal and the columns its expressions use.
   */
  private class Region {
    val tables = mutable.ArrayBuffer.empty[LogicalPlan]
    val joins = mutable.ArrayBuffer.empty[Join]
    val equalities = mutable.ArrayBuffer.empty[(Attribute, Attribute)]
    // by join, so that the uses of one join can be left out
    val uses = mutable.ArrayBuffer.empty[(Option[Join], AttributeSet)]

    def usedOutside(join: Join): AttributeSet =
      AttributeSet(uses.filterNot(_._1.exists(_ eq join)).flatMap(_._2))
  }

  private def collect(plan: LogicalPlan, region: Region): Unit = plan match {
    case p if isTable(p) =>
      region.tables += p
    case Project(projectList, child) if projectList.forall(_.deterministic) =>
      // an attribute that is only passed on is not a use of it
      region.uses += ((None, AttributeSet(
        projectList.filterNot(_.isInstanceOf[Attribute]).flatMap(_.references))))
      collect(child, region)
    case Filter(condition, child) if condition.deterministic =>
      addCondition(condition, None, region)
      collect(child, region)
    case j @ Join(left, right, Inner, condition, _) if condition.forall(_.deterministic) =>
      region.joins += j
      condition.foreach(addCondition(_, Some(j), region))
      collect(left, region)
      collect(right, region)
    case other =>
      // not looked into: everything it gives may be used by what is above
      region.uses += ((None, other.outputSet))
  }

  private def addCondition(condition: Expression, join: Option[Join], region: Region): Unit = {
    region.uses += ((join, condition.references))
    splitConjunctivePredicates(condition).foreach {
      case EqualTo(a: Attribute, b: Attribute) => region.equalities += ((a, b))
      case _ =>
    }
  }

  private def supported(dataType: DataType): Boolean = dataType match {
    case _: IntegralType | _: DecimalType | DateType | TimestampType | TimestampNTZType |
         BooleanType => true
    case s: StringType => s.supportsBinaryEquality
    case _ => false
  }

  private def rewriteOnce(root: LogicalPlan, usedAbove: AttributeSet): Option[LogicalPlan] = {
    val region = new Region
    collect(root, region)
    val candidates = region.joins.iterator.flatMap { join =>
      Iterator((join.left, join.right), (join.right, join.left)).flatMap { case (b, other) =>
        if (isTable(b)) rewriteJoin(join, b, other, region, usedAbove) else None
      }
    }
    if (candidates.hasNext) {
      val (join, replacement) = candidates.next()
      Some(replace(root, join, replacement))
    } else {
      None
    }
  }

  // The replacement has the replaced plan below it, so it is not looked into again.
  private def replace(
      plan: LogicalPlan, target: LogicalPlan, replacement: LogicalPlan): LogicalPlan = {
    if (plan eq target) replacement else plan.mapChildren(replace(_, target, replacement))
  }

  /** The plan that replaces `join` when its side `b` only tests for a second row of a key. */
  private def rewriteJoin(
      join: Join,
      b: LogicalPlan,
      other: LogicalPlan,
      region: Region,
      usedAbove: AttributeSet): Option[(Join, LogicalPlan)] = {
    val keys = mutable.ArrayBuffer.empty[(Attribute, Attribute)]
    val differ = mutable.ArrayBuffer.empty[(Attribute, Attribute)]
    var onlyKeysAndOneDifference = true
    // each pair is (column of b, column of the other side)
    def pair(x: Attribute, y: Attribute): Option[(Attribute, Attribute)] = {
      if (b.outputSet.contains(x) && other.outputSet.contains(y)) {
        Some((x, y))
      } else if (b.outputSet.contains(y) && other.outputSet.contains(x)) {
        Some((y, x))
      } else {
        None
      }
    }
    join.condition.toSeq.flatMap(splitConjunctivePredicates).foreach {
      case EqualTo(x: Attribute, y: Attribute) if pair(x, y).isDefined => keys += pair(x, y).get
      case Not(EqualTo(x: Attribute, y: Attribute)) if pair(x, y).isDefined =>
        differ += pair(x, y).get
      case _ => onlyKeysAndOneDifference = false
    }
    if (!onlyKeysAndOneDifference || differ.size != 1 || keys.isEmpty ||
        keys.map(_._1.exprId).distinct.size != keys.size) {
      return None
    }
    val (bValue, otherValue) = differ.head

    val otherRegion = new Region
    collect(other, otherRegion)
    // columns the other side has made equal, as sets of expression ids
    def equalTo(a: Attribute): Set[ExprId] = {
      var ids = Set(a.exprId)
      var grown = true
      while (grown) {
        val more = otherRegion.equalities.flatMap { case (x, y) =>
          if (ids(x.exprId)) Some(y.exprId) else if (ids(y.exprId)) Some(x.exprId) else None
        }
        grown = more.exists(!ids(_))
        ids ++= more
      }
      ids
    }

    val usedElsewhere = region.usedOutside(join) ++ usedAbove
    otherRegion.tables.iterator.flatMap { a =>
      // the same table: the columns of a and b correspond by position
      lazy val aOf = b.output.map(_.exprId).zip(a.output).toMap
      lazy val aValue = aOf(bValue.exprId)
      lazy val aKeys = keys.map { case (bKey, _) => aOf(bKey.exprId) }.toSeq
      val matches = a.deterministic && a.output.size == b.output.size && a.sameResult(b) &&
        aValue.exprId == otherValue.exprId &&
        keys.forall { case (bKey, otherKey) => equalTo(aOf(bKey.exprId))(otherKey.exprId) } &&
        // a has nothing but the keys and the compared column
        a.output.forall(c => c.exprId == aValue.exprId || aKeys.exists(_.exprId == c.exprId)) &&
        !aKeys.exists(_.exprId == aValue.exprId) &&
        supported(aValue.dataType) && aKeys.forall(k => supported(k.dataType)) &&
        !usedElsewhere.contains(aValue) && !usedElsewhere.contains(bValue)
      if (matches) {
        val keysWithTwoValues = twoValues(a, aKeys, aValue)
        val newOther = replace(other, a, keysWithTwoValues)
        // the columns of b that are still asked for are those of a
        val projectList = join.output.map { attr =>
          if (other.outputSet.contains(attr)) {
            attr
          } else if (attr.exprId == bValue.exprId) {
            Alias(otherValue, attr.name)(exprId = attr.exprId, qualifier = attr.qualifier)
          } else {
            val otherKey = keys.find(_._1.exprId == attr.exprId).get._2
            Alias(otherKey, attr.name)(exprId = attr.exprId, qualifier = attr.qualifier)
          }
        }
        Some((join, Project(projectList, newOther)))
      } else {
        None
      }
    }.take(1).toSeq.headOption
  }

  /**
   * The keys of `table` that have rows with two different values, each once, with the columns of
   * `table`. The value column is not used by what is above; it is kept so that the plan above
   * stays as it is, until column pruning removes it.
   */
  private def twoValues(
      table: LogicalPlan,
      keys: Seq[Attribute],
      value: Attribute): LogicalPlan = {
    val min = Alias(Min(value).toAggregateExpression(), "min")()
    val max = Alias(Max(value).toAggregateExpression(), "max")()
    val aggregate = Aggregate(keys, keys ++ Seq(min, max), table)
    val condition = (keys.map(IsNotNull(_): Expression) :+
      (Not(EqualTo(min.toAttribute, max.toAttribute)): Expression)).reduce(And(_, _))
    val projectList = table.output.map { attr =>
      if (attr.exprId == value.exprId) {
        Alias(min.toAttribute, attr.name)(exprId = attr.exprId, qualifier = attr.qualifier)
      } else {
        attr
      }
    }
    Project(projectList, Filter(condition, aggregate))
  }
}
