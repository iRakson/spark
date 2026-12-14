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

import org.apache.spark.sql.{QueryTest, Row}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Join, LogicalPlan}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/**
 * Eager aggregation must never change results: every query runs with the rule off and on and
 * must return the same rows, and the rule must actually fire where expected.
 */
class EagerAggregationEndToEndSuite extends QueryTest with SharedSparkSession {

  override def beforeAll(): Unit = {
    super.beforeAll()
    // fact: 20000 rows over 200 dimension keys; x has nulls; d is a decimal, y a double
    spark.range(20000).selectExpr(
      "cast(id % 200 as int) as k",
      "cast(id % 20 as int) as k2",
      "if(id % 7 = 0, null, cast(id % 1000 as int)) as x",
      "cast(id % 997 / 100 as decimal(7, 2)) as d",
      "cast(id as double) / 3 as y").write.saveAsTable("ea_fact")
    spark.range(200).selectExpr("cast(id as int) as k", "concat('g', cast(id % 10 as string)) as g")
      .write.saveAsTable("ea_dim")
    spark.range(20).selectExpr("cast(id as int) as k2", "cast(id % 4 as int) as g2")
      .write.saveAsTable("ea_dim2")
    Seq("ea_fact", "ea_dim", "ea_dim2").foreach { t =>
      sql(s"ANALYZE TABLE $t COMPUTE STATISTICS FOR ALL COLUMNS")
    }
  }

  override def afterAll(): Unit = {
    try {
      Seq("ea_fact", "ea_dim", "ea_dim2").foreach(t => sql(s"DROP TABLE IF EXISTS $t"))
    } finally {
      super.afterAll()
    }
  }

  private def pushedAggregates(plan: LogicalPlan): Int = plan.collect {
    case j: Join => Seq(j.left, j.right).count(_.isInstanceOf[Aggregate])
  }.sum

  // The test tables are small enough to broadcast; the broadcast condition has its own test.
  private def check(
      query: String,
      expectPushed: Boolean,
      skipBroadcastJoins: Boolean = false): Unit = {
    var expected: Seq[Row] = null
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.EAGER_AGGREGATION_ENABLED.key -> "false") {
      expected = sql(query).collect().toSeq
    }
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.EAGER_AGGREGATION_ENABLED.key -> "true",
        SQLConf.EAGER_AGGREGATION_MIN_INPUT_ROWS.key -> "0",
        SQLConf.EAGER_AGGREGATION_SKIP_BROADCAST_JOINS.key -> skipBroadcastJoins.toString) {
      val df = sql(query)
      checkAnswer(df, expected)
      val pushed = pushedAggregates(df.queryExecution.optimizedPlan)
      assert((pushed > 0) == expectPushed,
        s"pushed $pushed aggregates:\n${df.queryExecution.optimizedPlan.treeString}")
    }
  }

  private val join = "FROM ea_fact f JOIN ea_dim d ON f.k = d.k"

  test("sum, count, min, max over a join") {
    check(s"SELECT d.g, sum(f.x), count(f.x), count(*), min(f.x), max(f.x) $join GROUP BY d.g",
      expectPushed = true)
  }

  // Double sums depend on the order rows are added in, with or without the rule (as with any
  // change of partitioning), so double results are compared rounded. Decimals must match exactly.
  test("average keeps its type and rounding") {
    check(s"SELECT d.g, avg(f.x), avg(f.d), round(avg(f.y), 6) $join GROUP BY d.g",
      expectPushed = true)
  }

  test("decimal and double sums") {
    check(s"SELECT d.g, sum(f.d), round(sum(f.y), 3) $join GROUP BY d.g", expectPushed = true)
  }

  test("expressions over aggregates and grouping by both sides") {
    check(s"SELECT d.g, f.k2, sum(f.x) / count(*) AS r, max(f.d) - min(f.d) $join " +
      "GROUP BY d.g, f.k2", expectPushed = true)
  }

  test("groups whose values are all null") {
    // x is null for every fact row with id % 7 = 0; group by a fact column that isolates them
    check("SELECT d.g, f.k2, sum(f.x), count(f.x), avg(f.x), min(f.x) FROM " +
      "(SELECT * FROM ea_fact WHERE x IS NULL) f JOIN ea_dim d ON f.k = d.k GROUP BY d.g, f.k2",
      expectPushed = true)
  }

  test("two joins") {
    check("SELECT d.g, e.g2, sum(f.x), count(*), avg(f.d) FROM ea_fact f " +
      "JOIN ea_dim d ON f.k = d.k JOIN ea_dim2 e ON f.k2 = e.k2 GROUP BY d.g, e.g2",
      expectPushed = true)
  }

  test("a filter on the dimension") {
    check(s"SELECT d.g, sum(f.d) $join WHERE d.g IN ('g1', 'g2') GROUP BY d.g",
      expectPushed = true)
  }

  test("not applied when an aggregate reads both sides, or for DISTINCT") {
    check(s"SELECT d.g, sum(f.x + d.k) $join GROUP BY d.g", expectPushed = false)
    check(s"SELECT d.g, count(DISTINCT f.x) $join GROUP BY d.g", expectPushed = false)
  }

  test("the pushed aggregate and the join above it share one shuffle") {
    val query = "SELECT d.g, f.k2, sum(f.x) FROM ea_fact f JOIN ea_dim d ON f.k = d.k " +
      "GROUP BY d.g, f.k2"
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.EAGER_AGGREGATION_MIN_INPUT_ROWS.key -> "0") {
      val expected = withSQLConf(SQLConf.EAGER_AGGREGATION_ENABLED.key -> "false") {
        sql(query).collect().toSeq
      }
      withSQLConf(SQLConf.EAGER_AGGREGATION_ENABLED.key -> "true") {
        val df = sql(query)
        assert(pushedAggregates(df.queryExecution.optimizedPlan) == 1)
        checkAnswer(df, expected)
        // one shuffle per join side and one for the final aggregate: the partial aggregate,
        // grouped by (k, k2), is shuffled by the join key k alone
        val shuffles = df.queryExecution.executedPlan.collect {
          case e: org.apache.spark.sql.execution.exchange.ShuffleExchangeExec => e
        }
        assert(shuffles.size == 3, df.queryExecution.executedPlan)
      }
    }
  }

  test("not applied below a join whose other side is broadcast") {
    check(s"SELECT d.g, sum(f.x) $join GROUP BY d.g", expectPushed = false,
      skipBroadcastJoins = true)
    check(s"SELECT /*+ BROADCAST(d) */ d.g, sum(f.x) $join GROUP BY d.g", expectPushed = false,
      skipBroadcastJoins = true)
  }
}
