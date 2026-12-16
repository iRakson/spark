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
import org.apache.spark.sql.{QueryTest, Row}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Max, Min}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, LogicalPlan}
import org.apache.spark.sql.connector.catalog.InMemoryTableCatalog
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class RewriteSelfJoinExistenceSuite extends QueryTest with SharedSparkSession {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.catalog.testcat", classOf[InMemoryTableCatalog].getName)

  // Orders 1 to 8 of `sales`, by what the rewrite must tell apart:
  //   1: two rows, two warehouses          2: two rows, one warehouse
  //   3: one row                           4: three rows, two warehouses
  //   5: a warehouse and a null            6: two warehouses and a null
  //   7: only nulls                        8: two warehouses, also in a null order
  private val salesRows = Seq[(Option[Int], Option[Int], Int)](
    (Some(1), Some(10), 1), (Some(1), Some(11), 2),
    (Some(2), Some(10), 3), (Some(2), Some(10), 4),
    (Some(3), Some(10), 5),
    (Some(4), Some(10), 6), (Some(4), Some(10), 7), (Some(4), Some(12), 8),
    (Some(5), Some(10), 9), (Some(5), None, 10),
    (Some(6), Some(10), 11), (Some(6), None, 12), (Some(6), Some(11), 13),
    (Some(7), None, 14), (Some(7), None, 15),
    (Some(8), Some(10), 16), (Some(8), Some(11), 17),
    (None, Some(10), 18), (None, Some(11), 19))

  override def beforeAll(): Unit = {
    super.beforeAll()
    import testImplicits._
    sql("CREATE TABLE testcat.sales (order_number INT, warehouse INT, line INT, " +
      "site INT, price DOUBLE, code STRING)")
    salesRows.toDF("order_number", "warehouse", "line")
      .selectExpr("order_number", "warehouse", "line", "line % 2 AS site",
        "cast(warehouse AS DOUBLE) AS price", "cast(warehouse AS STRING) AS code")
      .writeTo("testcat.sales").append()
    sql("CREATE TABLE testcat.orders (o INT, w INT)")
    sql("INSERT INTO testcat.orders SELECT cast(id AS INT), 10 FROM range(0, 10)")
    sql("INSERT INTO testcat.orders VALUES (NULL, 10)")
    sql("CREATE TABLE testcat.returns (r INT)")
    sql("INSERT INTO testcat.returns VALUES (1), (1), (2), (4), (6), (9), (NULL)")
  }

  private val enabled = SQLConf.REWRITE_SELF_JOIN_EXISTENCE_ENABLED.key

  private def scansOfSales(plan: LogicalPlan): Int = plan.collect {
    case s: DataSourceV2ScanRelation if s.relation.name.endsWith(".sales") => s
  }.size

  private def minMaxAggregates(plan: LogicalPlan): Int = plan.collect {
    case a: Aggregate if a.aggregateExpressions.exists(_.exists(_.isInstanceOf[Min])) &&
      a.aggregateExpressions.exists(_.exists(_.isInstanceOf[Max])) => a
  }.size

  /**
   * Runs `query` with the rule off and on: the results are the same, and the plan with the rule
   * on has `scansAfter` scans of `sales` and `aggregates` aggregates of the rewrite.
   */
  private def check(
      query: String, scansBefore: Int, scansAfter: Int, aggregates: Int): Seq[Row] = {
    val expected = withSQLConf(enabled -> "false") {
      val df = sql(query)
      val plan = df.queryExecution.optimizedPlan
      assert(scansOfSales(plan) == scansBefore, plan)
      assert(minMaxAggregates(plan) == 0, plan)
      df.collect().toSeq
    }
    withSQLConf(enabled -> "true") {
      val df = sql(query)
      val plan = df.queryExecution.optimizedPlan
      assert(scansOfSales(plan) == scansAfter, plan)
      assert(minMaxAggregates(plan) == aggregates, plan)
      checkAnswer(df, expected)
    }
    expected
  }

  private def unchanged(query: String, scans: Int): Unit = check(query, scans, scans, 0)

  private val twoWarehouses =
    """SELECT s1.order_number FROM testcat.sales s1, testcat.sales s2
      |WHERE s1.order_number = s2.order_number AND s1.warehouse <> s2.warehouse""".stripMargin

  test("IN over a self-join") {
    val rows = check(
      s"SELECT o FROM testcat.orders WHERE o IN ($twoWarehouses) ORDER BY o", 2, 1, 1)
    assert(rows == Seq(Row(1), Row(4), Row(6), Row(8)))
  }

  test("IN over a self-join that returns the key of the other side") {
    check(
      """SELECT o FROM testcat.orders WHERE o IN (
        |  SELECT s2.order_number FROM testcat.sales s1, testcat.sales s2
        |  WHERE s1.order_number = s2.order_number AND s2.warehouse <> s1.warehouse)
        |ORDER BY o""".stripMargin, 2, 1, 1)
  }

  test("IN over a self-join joined to another table") {
    val rows = check(
      """SELECT o FROM testcat.orders WHERE o IN (
        |  SELECT r FROM testcat.returns, testcat.sales s1, testcat.sales s2
        |  WHERE r = s1.order_number AND s1.order_number = s2.order_number
        |    AND s1.warehouse <> s2.warehouse)
        |ORDER BY o""".stripMargin, 2, 1, 1)
    assert(rows == Seq(Row(1), Row(4), Row(6)))
  }

  test("both subqueries of a query") {
    val wsWh = s"WITH ws_wh AS (${twoWarehouses.replace("s1.order_number FROM",
      "s1.order_number, s1.warehouse wh1, s2.warehouse wh2 FROM")}) "
    val rows = check(
      wsWh + """SELECT count(DISTINCT o), sum(w) FROM testcat.orders
        |WHERE o IN (SELECT order_number FROM ws_wh)
        |  AND o IN (SELECT r FROM testcat.returns, ws_wh WHERE r = ws_wh.order_number)
        |""".stripMargin, 4, 2, 2)
    assert(rows == Seq(Row(3, 30)))
  }

  test("EXISTS and NOT EXISTS over a self-join") {
    val exists =
      """SELECT 1 FROM testcat.sales s1, testcat.sales s2
        |WHERE s1.order_number = s2.order_number AND s1.warehouse <> s2.warehouse
        |  AND s1.order_number = o""".stripMargin
    val in = check(s"SELECT o FROM testcat.orders WHERE EXISTS ($exists) ORDER BY o", 2, 1, 1)
    assert(in == Seq(Row(1), Row(4), Row(6), Row(8)))
    val notIn = check(
      s"SELECT o FROM testcat.orders WHERE NOT EXISTS ($exists) ORDER BY o", 2, 1, 1)
    assert(notIn == Seq(Row(null), Row(0), Row(2), Row(3), Row(5), Row(7), Row(9)))
  }

  test("NOT IN over a self-join") {
    check(s"SELECT o FROM testcat.orders WHERE o NOT IN ($twoWarehouses) ORDER BY o", 2, 1, 1)
  }

  test("a key of two columns") {
    check(
      """SELECT o FROM testcat.orders WHERE o IN (
        |  SELECT s1.order_number FROM testcat.sales s1, testcat.sales s2
        |  WHERE s1.order_number = s2.order_number AND s1.site = s2.site
        |    AND s1.warehouse <> s2.warehouse)
        |ORDER BY o""".stripMargin, 2, 1, 1)
  }

  test("a compared column of strings") {
    val rows = check(
      """SELECT o FROM testcat.orders WHERE o IN (
        |  SELECT s1.order_number FROM testcat.sales s1, testcat.sales s2
        |  WHERE s1.order_number = s2.order_number AND s1.code <> s2.code)
        |ORDER BY o""".stripMargin, 2, 1, 1)
    assert(rows == Seq(Row(1), Row(4), Row(6), Row(8)))
  }

  test("the same filter on both sides") {
    check(
      """SELECT o FROM testcat.orders WHERE o IN (
        |  SELECT s1.order_number FROM testcat.sales s1, testcat.sales s2
        |  WHERE s1.order_number = s2.order_number AND s1.warehouse <> s2.warehouse
        |    AND s1.warehouse > 10 AND s2.warehouse > 10)
        |ORDER BY o""".stripMargin, 2, 1, 1)
  }

  test("not rewritten: the rows of the join are counted") {
    unchanged(s"SELECT count(*) FROM ($twoWarehouses)", 2)
    unchanged(
      s"SELECT o, n FROM testcat.orders JOIN (SELECT order_number, count(*) n FROM " +
        s"($twoWarehouses) GROUP BY order_number) ON o = order_number ORDER BY o", 2)
  }

  test("not rewritten: the sides are filtered differently") {
    unchanged(
      """SELECT o FROM testcat.orders WHERE o IN (
        |  SELECT s1.order_number FROM testcat.sales s1, testcat.sales s2
        |  WHERE s1.order_number = s2.order_number AND s1.warehouse <> s2.warehouse
        |    AND s1.line > 3)
        |ORDER BY o""".stripMargin, 2)
  }

  test("not rewritten: the compared column is used above") {
    unchanged(
      """SELECT o FROM testcat.orders WHERE EXISTS (
        |  SELECT 1 FROM testcat.sales s1, testcat.sales s2
        |  WHERE s1.order_number = s2.order_number AND s1.warehouse <> s2.warehouse
        |    AND s1.order_number = o AND s1.warehouse = w)
        |ORDER BY o""".stripMargin, 2)
  }

  test("not rewritten: another column of the table is used") {
    unchanged(
      """SELECT o FROM testcat.orders WHERE EXISTS (
        |  SELECT 1 FROM testcat.sales s1, testcat.sales s2
        |  WHERE s1.order_number = s2.order_number AND s1.warehouse <> s2.warehouse
        |    AND s1.order_number = o AND s1.line = w)
        |ORDER BY o""".stripMargin, 2)
  }

  test("not rewritten: other conditions between the sides") {
    unchanged(
      """SELECT o FROM testcat.orders WHERE o IN (
        |  SELECT s1.order_number FROM testcat.sales s1, testcat.sales s2
        |  WHERE s1.order_number = s2.order_number AND s1.warehouse < s2.warehouse)
        |ORDER BY o""".stripMargin, 2)
    unchanged(
      """SELECT o FROM testcat.orders WHERE o IN (
        |  SELECT s1.order_number FROM testcat.sales s1, testcat.sales s2
        |  WHERE s1.order_number = s2.order_number AND s1.warehouse <> s2.warehouse
        |    AND s1.line <> s2.line)
        |ORDER BY o""".stripMargin, 2)
  }

  test("not rewritten: a compared column of doubles") {
    unchanged(
      """SELECT o FROM testcat.orders WHERE o IN (
        |  SELECT s1.order_number FROM testcat.sales s1, testcat.sales s2
        |  WHERE s1.order_number = s2.order_number AND s1.price <> s2.price)
        |ORDER BY o""".stripMargin, 2)
  }

  test("not rewritten: a join of two tables") {
    sql("CREATE TABLE testcat.sales2 (order_number INT, warehouse INT)")
    sql("INSERT INTO testcat.sales2 SELECT order_number, warehouse FROM testcat.sales")
    unchanged(
      """SELECT o FROM testcat.orders WHERE o IN (
        |  SELECT s1.order_number FROM testcat.sales s1, testcat.sales2 s2
        |  WHERE s1.order_number = s2.order_number AND s1.warehouse <> s2.warehouse)
        |ORDER BY o""".stripMargin, 1)
  }
}
