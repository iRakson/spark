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

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.connector.catalog.InMemoryTableCatalog
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, DataSourceV2ScanRelation}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class MergeSubplansBeforeScanPushDownSuite extends QueryTest with SharedSparkSession {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.catalog.testcat", classOf[InMemoryTableCatalog].getName)
    .set(SQLConf.MERGE_SUBPLANS_SYMMETRIC_FILTER_PROPAGATION_ENABLED.key, "true")
    .set(SQLConf.MERGE_SUBPLANS_FILTER_PROPAGATION_THROUGH_JOIN_ENABLED.key, "true")

  override def beforeAll(): Unit = {
    super.beforeAll()
    sql("CREATE TABLE testcat.t (a INT, b INT, c STRING)")
    sql("INSERT INTO testcat.t SELECT id, id % 10, cast(id % 3 AS STRING) FROM range(100)")
    sql("CREATE TABLE testcat.d (k INT, v INT)")
    sql("INSERT INTO testcat.d SELECT id, id % 4 FROM range(10)")
  }

  private val enabled = SQLConf.MERGE_SUBPLANS_BEFORE_SCAN_PUSH_DOWN_ENABLED.key

  /** The number of scans of `table` in the optimized plan of `df`, and no relation is left. */
  private def scans(df: DataFrame, table: String = "t"): Int = {
    val plan = df.queryExecution.optimizedPlan
    val leftovers = plan.collectWithSubqueries {
      case r: DataSourceV2Relation => r
      case d: DeferredScanPushDown => d
    }
    assert(leftovers.isEmpty, plan)
    plan.collectWithSubqueries {
      case s: DataSourceV2ScanRelation if s.relation.name.endsWith("." + table) => s.canonicalized
    }.distinct.size
  }

  private def check(query: String, scansBefore: Int, scansAfter: Int): Unit = {
    val expected: Seq[Row] = withSQLConf(enabled -> "false") {
      val df = sql(query)
      assert(scans(df) == scansBefore)
      df.collect().toSeq
    }
    withSQLConf(enabled -> "true") {
      val df = sql(query)
      assert(scans(df) == scansAfter, df.queryExecution.optimizedPlan)
      checkAnswer(df, expected)
    }
  }

  test("scalar subqueries that aggregate a table with different filters and columns") {
    check(
      """SELECT
        |  (SELECT avg(a) FROM testcat.t WHERE b BETWEEN 1 AND 3),
        |  (SELECT sum(b) FROM testcat.t WHERE b BETWEEN 4 AND 6),
        |  (SELECT count(*) FROM testcat.t WHERE c = '1'),
        |  (SELECT max(a) FROM testcat.t)""".stripMargin,
      scansBefore = 4, scansAfter = 1)
  }

  test("scalar subqueries in a filter and under a conditional expression") {
    check(
      """SELECT k,
        |  CASE WHEN (SELECT count(*) FROM testcat.t WHERE b < 3) > 10
        |    THEN (SELECT avg(a) FROM testcat.t WHERE b < 3)
        |    ELSE (SELECT avg(b) FROM testcat.t WHERE b >= 5) END
        |FROM testcat.d
        |WHERE v < (SELECT max(b) FROM testcat.t WHERE a > 90)""".stripMargin,
      scansBefore = 2, scansAfter = 1)
  }

  test("aggregates without grouping that are joined") {
    check(
      """SELECT * FROM
        |  (SELECT avg(a) x, count(DISTINCT a) xd FROM testcat.t WHERE b BETWEEN 1 AND 3) s1,
        |  (SELECT avg(a) y, count(DISTINCT a) yd FROM testcat.t WHERE b BETWEEN 4 AND 6) s2,
        |  (SELECT count(*) z FROM testcat.t WHERE c = '2') s3""".stripMargin,
      // the table does not take filters: the scans of s1 and s2 are the same before
      scansBefore = 2, scansAfter = 1)
  }

  test("joined aggregates that differ in the filter of a joined table") {
    check(
      """SELECT * FROM
        |  (SELECT count(*) x FROM testcat.t JOIN testcat.d ON b = k WHERE v = 1 AND c = '1') s1,
        |  (SELECT count(*) y FROM testcat.t JOIN testcat.d ON b = k WHERE v = 2 AND c = '1') s2
        |""".stripMargin,
      scansBefore = 1, scansAfter = 1)
    withSQLConf(enabled -> "true") {
      val df = sql(
        """SELECT * FROM
          |  (SELECT count(*) x FROM testcat.t JOIN testcat.d ON b = k WHERE v = 1) s1,
          |  (SELECT count(*) y FROM testcat.t JOIN testcat.d ON b = k WHERE v = 2) s2
          |""".stripMargin)
      // one join of the two tables
      assert(scans(df, "d") == 1)
      assert(df.queryExecution.optimizedPlan.collectWithSubqueries {
        case j: org.apache.spark.sql.catalyst.plans.logical.Join if j.condition.nonEmpty =>
          j.canonicalized
      }.distinct.size == 1)
    }
  }

  test("subqueries that are not merged still get their scans") {
    Seq("true", "false").foreach { on =>
      withSQLConf(enabled -> on) {
        // a single aggregate subquery, a grouped one, one in an IN list and a nested one
        val df = sql(
          """SELECT k FROM testcat.d
            |WHERE v < (SELECT max(b) FROM testcat.t WHERE a > 90)
            |  AND k IN (SELECT b FROM testcat.t WHERE a < 50 GROUP BY b)
            |  AND k > (SELECT min(k) FROM testcat.d
            |           WHERE v <= (SELECT min(b) + 1 FROM testcat.t WHERE c = '0'))""".stripMargin)
        assert(scans(df) >= 1)
        checkAnswer(df, (1 to 9).filter(_ % 4 < 9).map(Row(_)))
      }
    }
  }
}
