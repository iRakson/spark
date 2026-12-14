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

package org.apache.spark.sql

import org.apache.spark.sql.catalyst.plans.logical.{Join, LogicalPlan, RepartitionByExpression}
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class CTEReuseAggregatedJoinsSuite extends QueryTest with SharedSparkSession
  with AdaptiveSparkPlanHelper {

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.range(0, 2000).selectExpr("id % 100 AS k", "id AS v").write.saveAsTable("fact")
    spark.range(0, 100).selectExpr("id AS k", "id % 5 AS g").write.saveAsTable("dim")
  }

  override def afterAll(): Unit = {
    try sql("DROP TABLE IF EXISTS fact") finally try sql("DROP TABLE IF EXISTS dim")
    finally super.afterAll()
  }

  // q24-like: the two references differ by a filter, so their inlined copies do not match.
  private val query =
    """WITH s AS (
      |  SELECT f.k, d.g, sum(f.v) AS total FROM fact f JOIN dim d ON f.k = d.k GROUP BY f.k, d.g)
      |SELECT g, sum(total) FROM s WHERE g = 1
      |GROUP BY g HAVING sum(total) > (SELECT 0.05 * avg(total) FROM s)""".stripMargin

  // a CTE that is not inlined is planned as a repartition shared by its references
  private def sharedCte(plan: LogicalPlan): Boolean = plan.collectFirst {
    case r: RepartitionByExpression => r
  }.isDefined

  private def factScans(df: DataFrame): Int = {
    val plan = df.queryExecution.executedPlan
    (plan +: subqueriesAll(plan)).map(p => collect(p) {
      case s: FileSourceScanExec if s.tableIdentifier.exists(_.table == "fact") => s
    }.size).sum
  }

  Seq(true, false).foreach { aqe =>
    test(s"an aggregated join CTE referenced twice is computed once (AQE $aqe)") {
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
        val expected = withSQLConf(SQLConf.CTE_REUSE_AGGREGATED_JOINS.key -> "false") {
          val df = sql(query)
          val rows = df.collect()
          assert(factScans(df) == 2, "both copies scan the fact table")
          rows
        }
        withSQLConf(SQLConf.CTE_REUSE_AGGREGATED_JOINS.key -> "true") {
          val df = sql(query)
          assert(sharedCte(df.queryExecution.optimizedPlan))
          checkAnswer(df, expected.toSeq)
          assert(factScans(df) == 1, df.queryExecution.executedPlan)
        }
      }
    }
  }

  test("CTEs without a join, or referenced once, are still inlined") {
    withSQLConf(SQLConf.CTE_REUSE_AGGREGATED_JOINS.key -> "true") {
      val noJoin = sql(
        """WITH s AS (SELECT k, sum(v) AS total FROM fact GROUP BY k)
          |SELECT * FROM s a JOIN s b ON a.k = b.k + 1""".stripMargin)
      assert(!sharedCte(noJoin.queryExecution.optimizedPlan))
      // q4-like: every reference reads its own slice, so a shared result saves nothing
      val allFiltered = sql(
        """WITH s AS (
          |  SELECT f.k, d.g, sum(f.v) AS total FROM fact f JOIN dim d ON f.k = d.k
          |  GROUP BY f.k, d.g)
          |SELECT * FROM s a JOIN s b ON a.k = b.k WHERE a.g = 1 AND b.g = 2""".stripMargin)
      assert(!sharedCte(allFiltered.queryExecution.optimizedPlan))
      // q1-like: no reference is filtered, so the inlined copies are equal and reuse exchanges
      val noneFiltered = sql(
        """WITH s AS (
          |  SELECT f.k, d.g, sum(f.v) AS total FROM fact f JOIN dim d ON f.k = d.k
          |  GROUP BY f.k, d.g)
          |SELECT * FROM s a WHERE a.total > (SELECT avg(total) FROM s b WHERE a.g = b.g)
          |""".stripMargin)
      assert(!sharedCte(noneFiltered.queryExecution.optimizedPlan))
      val once = sql(
        """WITH s AS (SELECT f.k, sum(f.v) AS total FROM fact f JOIN dim d ON f.k = d.k
          |GROUP BY f.k) SELECT * FROM s""".stripMargin)
      val plan = once.queryExecution.optimizedPlan
      assert(!sharedCte(plan))
      assert(plan.collectFirst { case j: Join => j }.isDefined)
    }
  }
}
