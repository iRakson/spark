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

import java.io.{File, PrintWriter}

import org.apache.spark.SparkConf
import org.apache.spark.sql.catalyst.plans.logical.{Join, LeafNode, LogicalPlan}
import org.apache.spark.sql.catalyst.util.resourceToString
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.internal.SQLConf

/**
 * Plan checks for lookup-join deferral (spark.sql.cbo.joinReorder.deferLookupJoins.enabled) and
 * CTE reuse (spark.sql.optimizer.cteReuse.aggregatedJoins.enabled) on TPC-DS with SF100
 * statistics and cost-based join reordering. Writes a per-query report to
 * target/cadence-plan-rules-report.txt.
 */
class CadencePlanRulesTPCDSSuite extends QueryTest with TPCDSBase {
  override def injectStats: Boolean = true

  // AQE off: the static plan shows every scan and exchange reuse.
  override protected def sparkConf: SparkConf =
    super.sparkConf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED, false)

  private val defer = SQLConf.JOIN_REORDER_DEFER_LOOKUP_JOINS.key -> "true"
  private val cteReuse = SQLConf.CTE_REUSE_AGGREGATED_JOINS.key -> "true"

  private def text(q: String): String = resourceToString(s"tpcds/$q.sql",
    classLoader = Thread.currentThread().getContextClassLoader)

  private def plans(q: String, confs: (String, String)*): (LogicalPlan, SparkPlan) =
    withSQLConf(confs: _*) {
      val qe = sql(text(q)).queryExecution
      (qe.optimizedPlan, qe.executedPlan)
    }

  private def tables(plan: LogicalPlan): Set[String] = plan.collect {
    case l: LogicalRelation => l.catalogTable.map(_.identifier.table).getOrElse("?")
    case l: LeafNode => l.nodeName
  }.toSet

  /** Table scans in the executed plan and its subqueries; reused exchanges are not rescanned. */
  private def scans(plan: SparkPlan): Seq[String] =
    (plan +: plan.subqueriesAll).flatMap(_.collect {
      case s: FileSourceScanExec => s.tableIdentifier.map(_.table).getOrElse("?")
    })

  /** The plan without expression IDs, to compare plans built by separate queries. */
  private def shape(plan: LogicalPlan): String = plan.toString.replaceAll("#\\d+", "")

  private def reused(plan: SparkPlan): Int =
    (plan +: plan.subqueriesAll).map(_.collect { case r: ReusedExchangeExec => r }.size).sum

  /** The tables on the other side of each join that brings in `table` alone. */
  private def joinedWith(plan: LogicalPlan, table: String): Seq[Set[String]] = plan.collect {
    case Join(l, r, _, _, _) if tables(r) == Set(table) => tables(l)
    case Join(l, r, _, _, _) if tables(l) == Set(table) => tables(r)
  }

  private val facts = Set("store_sales", "store_returns", "catalog_sales")

  test("q25 and q29: item and store are joined after the fact tables") {
    Seq("q25", "q29").foreach { q =>
      val (before, _) = plans(q)
      val (after, _) = plans(q, defer)
      Seq("item", "store").foreach { dim =>
        // without deferral, CBO joins at least one of them below a fact-to-fact join
        assert(joinedWith(after, dim).forall(facts.subsetOf), s"$q $dim:\n$after")
      }
      assert(Seq("item", "store").exists(d => !joinedWith(before, d).forall(facts.subsetOf)),
        s"$q: expected CBO to join a lookup early without deferral:\n$before")
    }
  }

  test("q24a and q24b: the ssales join is computed once with CTE reuse") {
    Seq("q24a", "q24b").foreach { q =>
      val (_, before) = plans(q)
      val (_, after) = plans(q, cteReuse)
      assert(scans(after).count(_ == "store_sales") == 1, s"$q:\n$after")
      assert(scans(before).count(_ == "store_sales") >= scans(after).count(_ == "store_sales"))
    }
  }

  test("all queries plan and run with both rules; report the plans they change") {
    val report = new PrintWriter(new File("target/cadence-plan-rules-report.txt"))
    // scalastyle:off println
    report.println(Seq("query", "deferChangesPlan", "cteChangesPlan", "scansOff", "scansCte",
      "reusedOff", "reusedCte").mkString("\t"))
    try {
      tpcdsQueries.foreach { q =>
        val (base, baseExec) = plans(q)
        val (deferred, _) = plans(q, defer)
        val (shared, sharedExec) = plans(q, cteReuse)
        report.println(Seq(q, shape(base) != shape(deferred),
          shape(base) != shape(shared), scans(baseExec).size,
          scans(sharedExec).size, reused(baseExec), reused(sharedExec)).mkString("\t"))
        // the tables are empty: this only checks that the plans execute (without ANSI, as some
        // queries divide by counts that are zero on empty tables)
        withSQLConf(defer, cteReuse, SQLConf.ANSI_ENABLED.key -> "false") {
          sql(text(q)).collect()
        }
      }
    } finally {
      report.close()
    }
    // scalastyle:on println
  }
}
