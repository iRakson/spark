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

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.analysis.DeduplicateRelations
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeMap, DynamicPruningSubquery, Expression, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{CTE, PLAN_EXPRESSION}
import org.apache.spark.sql.internal.SQLConf

/**
 * Replaces CTE references that have not been previously inlined with [[Repartition]] operations
 * which will then be planned as shuffles and reused across different reference points.
 *
 * Note that this rule should be called at the very end of the optimization phase to best guarantee
 * that CTE repartition shuffles are reused.
 */
object ReplaceCTERefWithRepartition extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan = plan match {
    case _: Subquery => plan
    case _ =>
      replaceWithRepartition(plan, mutable.HashMap.empty[Long, LogicalPlan])
  }

  private def canSkipExtraRepartition(p: LogicalPlan): Boolean = p match {
    case _: RepartitionOperation => true
    case _: RebalancePartitions => true
    case _ => false
  }

  /**
   * The keys to partition a shared CTE result by. With
   * spark.sql.optimizer.cteReuse.aggregatedJoins.enabled, a result that ends in an aggregate is
   * partitioned by the aggregate's grouping columns: the aggregate's own shuffle already
   * partitions it that way, so the planner drops the added shuffle and the references reuse the
   * aggregate's shuffle. Otherwise no keys: a round-robin shuffle of the whole result.
   */
  private def sharedPartitionKeys(plan: LogicalPlan): Seq[Expression] = {
    def groupingKeys(p: LogicalPlan): Seq[Expression] = p match {
      case a: Aggregate if a.groupingExpressions.nonEmpty &&
          a.groupingExpressions.forall(e => e.isInstanceOf[Attribute] &&
            a.outputSet.contains(e.asInstanceOf[Attribute])) =>
        a.groupingExpressions
      case Project(list, child) =>
        val keys = groupingKeys(child)
        if (keys.forall(k => list.exists(_.semanticEquals(k)))) keys else Nil
      case _ => Nil
    }
    if (conf.getConf(SQLConf.CTE_REUSE_AGGREGATED_JOINS)) groupingKeys(plan) else Nil
  }

  private def replaceWithRepartition(
      plan: LogicalPlan,
      cteMap: mutable.HashMap[Long, LogicalPlan]): LogicalPlan = plan match {
    case WithCTE(child, cteDefs) =>
      cteDefs.foreach { cteDef =>
        val inlined = replaceWithRepartition(cteDef.child, cteMap)
        val withRepartition =
          if (canSkipExtraRepartition(inlined) || cteDef.underSubquery) {
            // If the CTE definition plan itself is a repartition operation or if it hosts a merged
            // scalar subquery, we do not need to add an extra repartition shuffle.
            inlined
          } else {
            RepartitionByExpression(sharedPartitionKeys(inlined), inlined, None)
          }
        cteMap.put(cteDef.id, withRepartition)
      }
      replaceWithRepartition(child, cteMap)

    case ref: CTERelationRef =>
      val cteDefPlan = cteMap.getOrElse(ref.cteId,
        throw SparkException.internalError(
          s"No CTERelationDef found for CTERelationRef(cteId=${ref.cteId})."))

      if (ref.outputSet == cteDefPlan.outputSet) {
        cteDefPlan
      } else {
        val ctePlan = remapDynamicPruningBuildKeys(cteDefPlan, DeduplicateRelations(
          Join(cteDefPlan, cteDefPlan, Inner, None, JoinHint(None, None))).children(1))
        val projectList = ref.output.zip(ctePlan.output).map { case (tgtAttr, srcAttr) =>
          Alias(srcAttr, tgtAttr.name)(exprId = tgtAttr.exprId)
        }
        Project(projectList, ctePlan)
      }

    case _ if plan.containsPattern(CTE) =>
      plan
        .withNewChildren(plan.children.map(c => replaceWithRepartition(c, cteMap)))
        .transformExpressionsWithPruning(_.containsAllPatterns(PLAN_EXPRESSION, CTE)) {
          case e: SubqueryExpression =>
            e.withNewPlan(replaceWithRepartition(e.plan, cteMap))
        }

    case _ => plan
  }

  /**
   * DeduplicateRelations gives the copy of a CTE definition new attributes, including inside the
   * build query of a dynamic pruning filter, but not in that filter's build keys, which refer to
   * the build query's output. Points the build keys of each copied filter at the copied build
   * query's output.
   */
  private def remapDynamicPruningBuildKeys(
      original: LogicalPlan,
      copy: LogicalPlan): LogicalPlan = {
    val originals = original.collectWithSubqueries {
      case p => p.expressions.flatMap(_.collect { case d: DynamicPruningSubquery => d.exprId -> d })
    }.flatten.toMap
    if (originals.isEmpty) {
      copy
    } else {
      copy.transformAllExpressionsWithSubqueries {
        case d: DynamicPruningSubquery if originals.contains(d.exprId) =>
          val orig = originals(d.exprId)
          val mapping = AttributeMap(orig.buildQuery.output.zip(d.buildQuery.output))
          d.copy(buildKeys = orig.buildKeys.map(_.transform {
            case a: Attribute => mapping.getOrElse(a, a)
          }))
      }
    }
  }
}
