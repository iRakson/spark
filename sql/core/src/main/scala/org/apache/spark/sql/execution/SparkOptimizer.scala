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

package org.apache.spark.sql.execution

import org.apache.spark.sql.ExperimentalMethods
import org.apache.spark.sql.catalyst.catalog.SessionCatalog
import org.apache.spark.sql.catalyst.expressions.{Attribute, SubqueryExpression}
import org.apache.spark.sql.catalyst.optimizer._
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, LeafNode, LogicalPlan, Project, Statistics, Subquery}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.execution.datasources.{PruneFileSourcePartitions, PushVariantIntoScan, SchemaPruning, V1Writes}
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, GroupBasedRowLevelOperationScanPlanning, OptimizeMetadataOnlyDeleteFromTable, V2ScanPartitioningAndOrdering, V2ScanRelationPushDown, V2Writes}
import org.apache.spark.sql.execution.dynamicpruning.{CleanupDynamicPruningFilters, PartitionPruning, RowLevelOperationRuntimeGroupFiltering}
import org.apache.spark.sql.execution.python.{ExtractGroupingPythonUDFFromAggregate, ExtractPythonUDFFromAggregate, ExtractPythonUDFs, ExtractPythonUDTFs}
import org.apache.spark.sql.internal.SQLConf

class SparkOptimizer(
    catalogManager: CatalogManager,
    catalog: SessionCatalog,
    experimentalMethods: ExperimentalMethods)
  extends Optimizer(catalogManager) {

  // TODO: move SchemaPruning into catalyst
  private val scanPushDownRules: Seq[Rule[LogicalPlan]] = Seq(
    SchemaPruning,
    GroupBasedRowLevelOperationScanPlanning,
    V1Writes,
    V2ScanRelationPushDown,
    V2ScanPartitioningAndOrdering,
    V2Writes,
    PruneFileSourcePartitions,
    PushVariantIntoScan)

  override def earlyScanPushDownRules: Seq[Rule[LogicalPlan]] =
    new MergeSubplansBeforeScanPushDown(scanPushDownRules) +: scanPushDownRules

  override def preCBORules: Seq[Rule[LogicalPlan]] =
    Seq(OptimizeMetadataOnlyDeleteFromTable)

  override def defaultBatches: Seq[Batch] = flattenBatches(Seq(
    preOptimizationBatches,
    super.defaultBatches,
    Batch("Optimize Metadata Only Query", Once, OptimizeMetadataOnlyQuery(catalog)),
    // After the subqueries have become joins, and before runtime filters are planned.
    Batch("Rewrite Self Join Existence", Once, RewriteSelfJoinExistence),
    Batch("PartitionPruning", Once,
      PartitionPruning,
      // We can't run `OptimizeSubqueries` in this batch, as it will optimize the subqueries
      // twice which may break some optimizer rules that can only be applied once. The rule below
      // only invokes `OptimizeSubqueries` to optimize newly added subqueries.
      new RowLevelOperationRuntimeGroupFiltering(OptimizeSubqueries)),
    Batch("InjectRuntimeFilter", FixedPoint(1),
      InjectRuntimeFilter),
    Batch("MergeSubplans", Once,
      MergeSubplans,
      RewriteDistinctAggregates),
    Batch("Pushdown Filters from PartitionPruning", fixedPoint,
      PushDownPredicates),
    Batch("Cleanup filters that cannot be pushed down", Once,
      CleanupDynamicPruningFilters,
      // cleanup the unnecessary TrueLiteral predicates
      BooleanSimplification,
      PruneFilters),
    postHocOptimizationBatches,
    Batch("Extract Python UDFs", Once,
      ExtractPythonUDFFromJoinCondition,
      // `ExtractPythonUDFFromJoinCondition` can convert a join to a cartesian product.
      // Here, we rerun cartesian product check.
      CheckCartesianProducts,
      ExtractPythonUDFFromAggregate,
      // This must be executed after `ExtractPythonUDFFromAggregate` and before `ExtractPythonUDFs`.
      ExtractGroupingPythonUDFFromAggregate,
      ExtractPythonUDFs,
      ExtractPythonUDTFs,
      // The eval-python node may be between Project/Filter and the scan node, which breaks
      // column pruning and filter push-down. Here we rerun the related optimizer rules.
      ColumnPruning,
      LimitPushDown,
      PushPredicateThroughNonJoin,
      PushProjectionThroughLimitAndOffset,
      RemoveNoopOperators),
    Batch("Infer window group limit", Once,
      InferWindowGroupLimit,
      LimitPushDown,
      LimitPushDownThroughWindow,
      ConstantFolding,
      EliminateLimits),
    Batch("User Provided Optimizers", fixedPoint, experimentalMethods.extraOptimizations: _*),
    Batch("Replace CTE with Repartition", Once, ReplaceCTERefWithRepartition)))

  override def nonExcludableRules: Seq[String] = super.nonExcludableRules ++
    Seq(
      ExtractPythonUDFFromJoinCondition.ruleName,
      ExtractPythonUDFFromAggregate.ruleName,
      ExtractGroupingPythonUDFFromAggregate.ruleName,
      ExtractPythonUDFs.ruleName,
      GroupBasedRowLevelOperationScanPlanning.ruleName,
      V2ScanRelationPushDown.ruleName,
      V2ScanPartitioningAndOrdering.ruleName,
      V2Writes.ruleName,
      ReplaceCTERefWithRepartition.ruleName)

  /**
   * Optimization batches that are executed before the regular optimization batches (also before
   * the finish analysis batch).
   */
  def preOptimizationBatches: Seq[Batch] = Nil

  /**
   * Optimization batches that are executed after the regular optimization batches, but before the
   * batch executing the [[ExperimentalMethods]] optimizer rules. This hook can be used to add
   * custom optimizer batches to the Spark optimizer.
   *
   * Note that 'Extract Python UDFs' batch is an exception and ran after the batches defined here.
   */
   def postHocOptimizationBatches: Seq[Batch] = Nil
}

/**
 * [[MergeSubplans]], applied before filters and columns are pushed into the scans of Data Source
 * V2 tables. The scans of two subplans that read a table with different filters or columns are
 * different once they are built, and the subplans are then not merged; before, both read the same
 * relation under a `Filter` and a `Project`, which [[MergeSubplans]] merges, and one scan is
 * built with the filter and the columns of the merged plan.
 *
 * A subquery is optimized, and its scans are built, before the plan it is in. The scan of a
 * subquery that only aggregates one table without grouping is therefore held back
 * ([[DeferredScanPushDown]]) until the plan the subquery is in gets here: its subplans are merged
 * first and `scanPushDownRules` are then applied to the subqueries that are left.
 */
class MergeSubplansBeforeScanPushDown(scanPushDownRules: Seq[Rule[LogicalPlan]])
  extends Rule[LogicalPlan] {

  override val ruleName: String = classOf[MergeSubplansBeforeScanPushDown].getName

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.getConf(SQLConf.MERGE_SUBPLANS_BEFORE_SCAN_PUSH_DOWN_ENABLED)) {
      plan
    } else {
      plan match {
        case s @ Subquery(child, false) if aggregatesOneTable(child) =>
          s.copy(child = child.transformUp {
            case r: DataSourceV2Relation => DeferredScanPushDown(r)
          })
        case _ if !hasRelation(plan) => plan
        case _ => pushDownInSubqueries(MergeSubplans(resume(plan)))
      }
    }
  }

  private def hasRelation(plan: LogicalPlan): Boolean = plan.exists {
    case _: DataSourceV2Relation | _: DeferredScanPushDown => true
    case p => p.expressions.exists(_.exists {
      case s: SubqueryExpression => hasRelation(s.plan)
      case _ => false
    })
  }

  // Projections, filters and aggregates without grouping of one table, and no subquery
  private def aggregatesOneTable(plan: LogicalPlan): Boolean = {
    def chain(p: LogicalPlan): Boolean = p match {
      case Project(_, child) => chain(child)
      case Filter(_, child) => chain(child)
      case Aggregate(grouping, _, child, _) => grouping.isEmpty && chain(child)
      case r: DataSourceV2Relation => !r.isStreaming
      // held back already: this rule is applied to a plan more than once
      case _: DeferredScanPushDown => true
      case _ => false
    }
    chain(plan) && plan.exists(_.isInstanceOf[Aggregate]) &&
      !plan.exists(_.expressions.exists(SubqueryExpression.hasSubquery))
  }

  private def resume(plan: LogicalPlan): LogicalPlan = plan.transformUpWithSubqueries {
    case DeferredScanPushDown(relation) => relation
  }

  // The scans of the plan itself are built by the rules after this one.
  private def pushDownInSubqueries(plan: LogicalPlan): LogicalPlan = {
    plan.transformAllExpressionsWithSubqueries {
      case s: SubqueryExpression if s.plan.exists(_.isInstanceOf[DataSourceV2Relation]) =>
        s.withNewPlan(scanPushDownRules.foldLeft(s.plan)((p, rule) => rule(p)))
    }
  }
}

/** A relation of a subquery whose scan is built with the plan the subquery is in. */
case class DeferredScanPushDown(relation: DataSourceV2Relation) extends LeafNode {
  override def output: Seq[Attribute] = relation.output
  override def computeStats(): Statistics = relation.computeStats()
}
