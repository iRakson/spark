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

package org.apache.spark.sql.catalyst.statsEstimation

import java.sql.{Date, Timestamp}

import scala.collection.mutable

import org.apache.datasketches.theta.UpdateSketch

import org.apache.spark.sql.catalyst.expressions.{And, Attribute, AttributeMap, AttributeReference, AttributeSet, EqualTo, Expression, LessThan, Literal, Not, Rand}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils._
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.ProvidesKeySketches
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DateType, TimestampType, _}


class JoinEstimationSuite extends StatsEstimationTestBase with SQLHelper {

  /** Set up tables and its columns for testing */
  private val columnInfo: AttributeMap[ColumnStat] = AttributeMap(Seq(
    attr("key-1-5") -> ColumnStat(distinctCount = Some(5), min = Some(1), max = Some(5),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
    attr("key-5-9") -> ColumnStat(distinctCount = Some(5), min = Some(5), max = Some(9),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
    attr("key-1-2") -> ColumnStat(distinctCount = Some(2), min = Some(1), max = Some(2),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
    attr("key-2-4") -> ColumnStat(distinctCount = Some(3), min = Some(2), max = Some(4),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
    attr("key-2-3") -> ColumnStat(distinctCount = Some(2), min = Some(2), max = Some(3),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))
  ))

  private val nameToAttr: Map[String, Attribute] = columnInfo.map(kv => kv._1.name -> kv._1)
  private val nameToColInfo: Map[String, (Attribute, ColumnStat)] =
    columnInfo.map(kv => kv._1.name -> kv)

  // Suppose table1 (key-1-5 int, key-5-9 int) has 5 records: (1, 9), (2, 8), (3, 7), (4, 6), (5, 5)
  private val table1 = StatsTestPlan(
    outputList = Seq("key-1-5", "key-5-9").map(nameToAttr),
    rowCount = 5,
    attributeStats = AttributeMap(Seq("key-1-5", "key-5-9").map(nameToColInfo)))

  // Suppose table2 (key-1-2 int, key-2-4 int) has 3 records: (1, 2), (2, 3), (2, 4)
  private val table2 = StatsTestPlan(
    outputList = Seq("key-1-2", "key-2-4").map(nameToAttr),
    rowCount = 3,
    attributeStats = AttributeMap(Seq("key-1-2", "key-2-4").map(nameToColInfo)))

  // Suppose table3 (key-1-2 int, key-2-3 int) has 2 records: (1, 2), (2, 3)
  private val table3 = StatsTestPlan(
    outputList = Seq("key-1-2", "key-2-3").map(nameToAttr),
    rowCount = 2,
    attributeStats = AttributeMap(Seq("key-1-2", "key-2-3").map(nameToColInfo)))

  private def estimateByHistogram(
      leftHistogram: Histogram,
      rightHistogram: Histogram,
      expectedMin: Any,
      expectedMax: Any,
      expectedNdv: Long,
      expectedRows: Long): Unit = {
    val col1 = attr("key1")
    val col2 = attr("key2")
    val c1 = generateJoinChild(col1, leftHistogram, expectedMin, expectedMax)
    val c2 = generateJoinChild(col2, rightHistogram, expectedMin, expectedMax)

    val c1JoinC2 = Join(c1, c2, Inner, Some(EqualTo(col1, col2)), JoinHint.NONE)
    val c2JoinC1 = Join(c2, c1, Inner, Some(EqualTo(col2, col1)), JoinHint.NONE)
    val expectedStatsAfterJoin = Statistics(
      sizeInBytes = expectedRows * (8 + 2 * 4),
      rowCount = Some(expectedRows),
      attributeStats = AttributeMap(Seq(
        col1 -> c1.stats.attributeStats(col1).copy(
          distinctCount = Some(expectedNdv),
          min = Some(expectedMin), max = Some(expectedMax)),
        col2 -> c2.stats.attributeStats(col2).copy(
          distinctCount = Some(expectedNdv),
          min = Some(expectedMin), max = Some(expectedMax))))
    )

    // Join order should not affect estimation result.
    Seq(c1JoinC2, c2JoinC1).foreach { join =>
      assert(join.stats == expectedStatsAfterJoin)
    }
  }

  private def generateJoinChild(
      col: Attribute,
      histogram: Histogram,
      expectedMin: Any,
      expectedMax: Any): LogicalPlan = {
    val colStat = inferColumnStat(histogram, expectedMin, expectedMax)
    StatsTestPlan(
      outputList = Seq(col),
      rowCount = (histogram.height * histogram.bins.length).toLong,
      attributeStats = AttributeMap(Seq(col -> colStat)))
  }

  /** Column statistics should be consistent with histograms in tests. */
  private def inferColumnStat(
      histogram: Histogram,
      expectedMin: Any,
      expectedMax: Any): ColumnStat = {

    var ndv = 0L
    for (i <- histogram.bins.indices) {
      val bin = histogram.bins(i)
      if (i == 0 || bin.hi != histogram.bins(i - 1).hi) {
        ndv += bin.ndv
      }
    }
    ColumnStat(distinctCount = Some(ndv),
      min = Some(expectedMin), max = Some(expectedMax),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4),
      histogram = Some(histogram))
  }

  test("equi-height histograms: a bin is contained by another one") {
    val histogram1 = Histogram(height = 300, Array(
      HistogramBin(lo = 10, hi = 30, ndv = 10), HistogramBin(lo = 30, hi = 60, ndv = 30)))
    val histogram2 = Histogram(height = 100, Array(
      HistogramBin(lo = 0, hi = 50, ndv = 50), HistogramBin(lo = 50, hi = 100, ndv = 40)))
    // test bin trimming
    val (t0, h0) = trimBin(histogram2.bins(0), height = 100, lowerBound = 10, upperBound = 60)
    assert(t0 == HistogramBin(lo = 10, hi = 50, ndv = 40) && h0 == 80)
    val (t1, h1) = trimBin(histogram2.bins(1), height = 100, lowerBound = 10, upperBound = 60)
    assert(t1 == HistogramBin(lo = 50, hi = 60, ndv = 8) && h1 == 20)

    val expectedRanges = Seq(
      // histogram1.bins(0) overlaps t0
      OverlappedRange(10, 30, 10, 40 * 1 / 2, 300, 80 * 1 / 2),
      // histogram1.bins(1) overlaps t0
      OverlappedRange(30, 50, 30 * 2 / 3, 40 * 1 / 2, 300 * 2 / 3, 80 * 1 / 2),
      // histogram1.bins(1) overlaps t1
      OverlappedRange(50, 60, 30 * 1 / 3, 8, 300 * 1 / 3, 20)
    )
    assert(expectedRanges.equals(
      getOverlappedRanges(histogram1, histogram2, lowerBound = 10, upperBound = 60)))

    estimateByHistogram(
      leftHistogram = histogram1,
      rightHistogram = histogram2,
      expectedMin = 10,
      expectedMax = 60,
      expectedNdv = 10 + 20 + 8,
      expectedRows = 300 * 40 / 20 + 200 * 40 / 20 + 100 * 20 / 10)
  }

  test("equi-height histograms: a bin has only one value after trimming") {
    val histogram1 = Histogram(height = 300, Array(
      HistogramBin(lo = 50, hi = 60, ndv = 10), HistogramBin(lo = 60, hi = 75, ndv = 3)))
    val histogram2 = Histogram(height = 100, Array(
      HistogramBin(lo = 0, hi = 50, ndv = 50), HistogramBin(lo = 50, hi = 100, ndv = 40)))
    // test bin trimming
    val (t0, h0) = trimBin(histogram2.bins(0), height = 100, lowerBound = 50, upperBound = 75)
    assert(t0 == HistogramBin(lo = 50, hi = 50, ndv = 1) && h0 == 2)
    val (t1, h1) = trimBin(histogram2.bins(1), height = 100, lowerBound = 50, upperBound = 75)
    assert(t1 == HistogramBin(lo = 50, hi = 75, ndv = 20) && h1 == 50)

    val expectedRanges = Seq(
      // histogram1.bins(0) overlaps t0
      OverlappedRange(50, 50, 1, 1, 300 / 10, 2),
      // histogram1.bins(0) overlaps t1
      OverlappedRange(50, 60, 10, 20 * 10 / 25, 300, 50 * 10 / 25),
      // histogram1.bins(1) overlaps t1
      OverlappedRange(60, 75, 3, 20 * 15 / 25, 300, 50 * 15 / 25)
    )
    assert(expectedRanges.equals(
      getOverlappedRanges(histogram1, histogram2, lowerBound = 50, upperBound = 75)))

    estimateByHistogram(
      leftHistogram = histogram1,
      rightHistogram = histogram2,
      expectedMin = 50,
      expectedMax = 75,
      expectedNdv = 1 + 8 + 3,
      expectedRows = 30 * 2 / 1 + 300 * 20 / 10 + 300 * 30 / 12)
  }

  test("equi-height histograms: skew distribution (some bins have only one value)") {
    val histogram1 = Histogram(height = 300, Array(
      HistogramBin(lo = 30, hi = 30, ndv = 1),
      HistogramBin(lo = 30, hi = 30, ndv = 1),
      HistogramBin(lo = 30, hi = 60, ndv = 30)))
    val histogram2 = Histogram(height = 100, Array(
      HistogramBin(lo = 0, hi = 50, ndv = 50), HistogramBin(lo = 50, hi = 100, ndv = 40)))
    // test bin trimming
    val (t0, h0) = trimBin(histogram2.bins(0), height = 100, lowerBound = 30, upperBound = 60)
    assert(t0 == HistogramBin(lo = 30, hi = 50, ndv = 20) && h0 == 40)
    val (t1, h1) = trimBin(histogram2.bins(1), height = 100, lowerBound = 30, upperBound = 60)
    assert(t1 ==HistogramBin(lo = 50, hi = 60, ndv = 8) && h1 == 20)

    val expectedRanges = Seq(
      OverlappedRange(30, 30, 1, 1, 300, 40 / 20),
      OverlappedRange(30, 30, 1, 1, 300, 40 / 20),
      OverlappedRange(30, 50, 30 * 2 / 3, 20, 300 * 2 / 3, 40),
      OverlappedRange(50, 60, 30 * 1 / 3, 8, 300 * 1 / 3, 20)
    )
    assert(expectedRanges.equals(
      getOverlappedRanges(histogram1, histogram2, lowerBound = 30, upperBound = 60)))

    estimateByHistogram(
      leftHistogram = histogram1,
      rightHistogram = histogram2,
      expectedMin = 30,
      expectedMax = 60,
      expectedNdv = 1 + 20 + 8,
      expectedRows = 300 * 2 / 1 + 300 * 2 / 1 + 200 * 40 / 20 + 100 * 20 / 10)
  }

  test("equi-height histograms: skew distribution (histograms have different skewed values") {
    val histogram1 = Histogram(height = 300, Array(
      HistogramBin(lo = 30, hi = 30, ndv = 1), HistogramBin(lo = 30, hi = 60, ndv = 30)))
    val histogram2 = Histogram(height = 100, Array(
      HistogramBin(lo = 0, hi = 50, ndv = 50), HistogramBin(lo = 50, hi = 50, ndv = 1)))
    // test bin trimming
    val (t0, h0) = trimBin(histogram1.bins(1), height = 300, lowerBound = 30, upperBound = 50)
    assert(t0 == HistogramBin(lo = 30, hi = 50, ndv = 20) && h0 == 200)
    val (t1, h1) = trimBin(histogram2.bins(0), height = 100, lowerBound = 30, upperBound = 50)
    assert(t1 == HistogramBin(lo = 30, hi = 50, ndv = 20) && h1 == 40)

    val expectedRanges = Seq(
      OverlappedRange(30, 30, 1, 1, 300, 40 / 20),
      OverlappedRange(30, 50, 20, 20, 200, 40),
      OverlappedRange(50, 50, 1, 1, 200 / 20, 100)
    )
    assert(expectedRanges.equals(
      getOverlappedRanges(histogram1, histogram2, lowerBound = 30, upperBound = 50)))

    estimateByHistogram(
      leftHistogram = histogram1,
      rightHistogram = histogram2,
      expectedMin = 30,
      expectedMax = 50,
      expectedNdv = 1 + 20,
      expectedRows = 300 * 2 / 1 + 200 * 40 / 20 + 10 * 100 / 1)
  }

  test("equi-height histograms: skew distribution (both histograms have the same skewed value") {
    val histogram1 = Histogram(height = 300, Array(
      HistogramBin(lo = 30, hi = 30, ndv = 1), HistogramBin(lo = 30, hi = 60, ndv = 30)))
    val histogram2 = Histogram(height = 150, Array(
      HistogramBin(lo = 0, hi = 30, ndv = 30), HistogramBin(lo = 30, hi = 30, ndv = 1)))
    // test bin trimming
    val (t0, h0) = trimBin(histogram1.bins(1), height = 300, lowerBound = 30, upperBound = 30)
    assert(t0 == HistogramBin(lo = 30, hi = 30, ndv = 1) && h0 == 10)
    val (t1, h1) = trimBin(histogram2.bins(0), height = 150, lowerBound = 30, upperBound = 30)
    assert(t1 == HistogramBin(lo = 30, hi = 30, ndv = 1) && h1 == 5)

    val expectedRanges = Seq(
      OverlappedRange(30, 30, 1, 1, 300, 5),
      OverlappedRange(30, 30, 1, 1, 300, 150),
      OverlappedRange(30, 30, 1, 1, 10, 5),
      OverlappedRange(30, 30, 1, 1, 10, 150)
    )
    assert(expectedRanges.equals(
      getOverlappedRanges(histogram1, histogram2, lowerBound = 30, upperBound = 30)))

    estimateByHistogram(
      leftHistogram = histogram1,
      rightHistogram = histogram2,
      expectedMin = 30,
      expectedMax = 30,
      // only one value: 30
      expectedNdv = 1,
      expectedRows = 300 * 5 / 1 + 300 * 150 / 1 + 10 * 5 / 1 + 10 * 150 / 1)
  }

  test("cross join") {
    // table1 (key-1-5 int, key-5-9 int): (1, 9), (2, 8), (3, 7), (4, 6), (5, 5)
    // table2 (key-1-2 int, key-2-4 int): (1, 2), (2, 3), (2, 4)
    val join = Join(table1, table2, Cross, None, JoinHint.NONE)
    val expectedStats = Statistics(
      sizeInBytes = 5 * 3 * (8 + 4 * 4),
      rowCount = Some(5 * 3),
      // Keep the column stat from both sides unchanged.
      attributeStats = AttributeMap(
        Seq("key-1-5", "key-5-9", "key-1-2", "key-2-4").map(nameToColInfo)))
    assert(join.stats == expectedStats)
  }

  test("disjoint inner join") {
    // table1 (key-1-5 int, key-5-9 int): (1, 9), (2, 8), (3, 7), (4, 6), (5, 5)
    // table2 (key-1-2 int, key-2-4 int): (1, 2), (2, 3), (2, 4)
    // key-5-9 and key-2-4 are disjoint
    val join = Join(table1, table2, Inner,
      Some(EqualTo(nameToAttr("key-5-9"), nameToAttr("key-2-4"))), JoinHint.NONE)
    val expectedStats = Statistics(
      sizeInBytes = 1,
      rowCount = Some(0),
      attributeStats = AttributeMap(Nil))
    assert(join.stats == expectedStats)
  }

  test("disjoint left outer join") {
    // table1 (key-1-5 int, key-5-9 int): (1, 9), (2, 8), (3, 7), (4, 6), (5, 5)
    // table2 (key-1-2 int, key-2-4 int): (1, 2), (2, 3), (2, 4)
    // key-5-9 and key-2-4 are disjoint
    val join = Join(table1, table2, LeftOuter,
      Some(EqualTo(nameToAttr("key-5-9"), nameToAttr("key-2-4"))), JoinHint.NONE)
    val expectedStats = Statistics(
      sizeInBytes = 5 * (8 + 4 * 4),
      rowCount = Some(5),
      attributeStats = AttributeMap(Seq("key-1-5", "key-5-9").map(nameToColInfo) ++
        // Null count for right side columns = left row count
        Seq(nameToAttr("key-1-2") -> nullColumnStat(nameToAttr("key-1-2").dataType, 5),
          nameToAttr("key-2-4") -> nullColumnStat(nameToAttr("key-2-4").dataType, 5))))
    assert(join.stats == expectedStats)
  }

  test("disjoint right outer join") {
    // table1 (key-1-5 int, key-5-9 int): (1, 9), (2, 8), (3, 7), (4, 6), (5, 5)
    // table2 (key-1-2 int, key-2-4 int): (1, 2), (2, 3), (2, 4)
    // key-5-9 and key-2-4 are disjoint
    val join = Join(table1, table2, RightOuter,
      Some(EqualTo(nameToAttr("key-5-9"), nameToAttr("key-2-4"))), JoinHint.NONE)
    val expectedStats = Statistics(
      sizeInBytes = 3 * (8 + 4 * 4),
      rowCount = Some(3),
      attributeStats = AttributeMap(Seq("key-1-2", "key-2-4").map(nameToColInfo) ++
        // Null count for left side columns = right row count
        Seq(nameToAttr("key-1-5") -> nullColumnStat(nameToAttr("key-1-5").dataType, 3),
          nameToAttr("key-5-9") -> nullColumnStat(nameToAttr("key-5-9").dataType, 3))))
    assert(join.stats == expectedStats)
  }

  test("disjoint full outer join") {
    // table1 (key-1-5 int, key-5-9 int): (1, 9), (2, 8), (3, 7), (4, 6), (5, 5)
    // table2 (key-1-2 int, key-2-4 int): (1, 2), (2, 3), (2, 4)
    // key-5-9 and key-2-4 are disjoint
    val join = Join(table1, table2, FullOuter,
      Some(EqualTo(nameToAttr("key-5-9"), nameToAttr("key-2-4"))), JoinHint.NONE)
    val expectedStats = Statistics(
      sizeInBytes = (5 + 3) * (8 + 4 * 4),
      rowCount = Some(5 + 3),
      attributeStats = AttributeMap(
        // Update null count in column stats.
        Seq(nameToAttr("key-1-5") -> columnInfo(nameToAttr("key-1-5")).copy(nullCount = Some(3)),
          nameToAttr("key-5-9") -> columnInfo(nameToAttr("key-5-9")).copy(nullCount = Some(3)),
          nameToAttr("key-1-2") -> columnInfo(nameToAttr("key-1-2")).copy(nullCount = Some(5)),
          nameToAttr("key-2-4") -> columnInfo(nameToAttr("key-2-4")).copy(nullCount = Some(5)))))
    assert(join.stats == expectedStats)
  }

  test("inner join") {
    // table1 (key-1-5 int, key-5-9 int): (1, 9), (2, 8), (3, 7), (4, 6), (5, 5)
    // table2 (key-1-2 int, key-2-4 int): (1, 2), (2, 3), (2, 4)
    val join = Join(table1, table2, Inner,
      Some(EqualTo(nameToAttr("key-1-5"), nameToAttr("key-1-2"))), JoinHint.NONE)
    // Update column stats for equi-join keys (key-1-5 and key-1-2).
    val joinedColStat = ColumnStat(distinctCount = Some(2), min = Some(1), max = Some(2),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))
    // Update column stat for other column if #outputRow / #sideRow < 1 (key-5-9), or keep it
    // unchanged (key-2-4).
    val colStatForkey59 = nameToColInfo("key-5-9")._2.copy(distinctCount = Some(5 * 3 / 5))

    val expectedStats = Statistics(
      sizeInBytes = 3 * (8 + 4 * 4),
      rowCount = Some(3),
      attributeStats = AttributeMap(
        Seq(nameToAttr("key-1-5") -> joinedColStat, nameToAttr("key-1-2") -> joinedColStat,
          nameToAttr("key-5-9") -> colStatForkey59, nameToColInfo("key-2-4"))))
    assert(join.stats == expectedStats)
  }

  test("inner join with multiple equi-join keys") {
    // table2 (key-1-2 int, key-2-4 int): (1, 2), (2, 3), (2, 4)
    // table3 (key-1-2 int, key-2-3 int): (1, 2), (2, 3)
    val join = Join(table2, table3, Inner, Some(
      And(EqualTo(nameToAttr("key-1-2"), nameToAttr("key-1-2")),
        EqualTo(nameToAttr("key-2-4"), nameToAttr("key-2-3")))), JoinHint.NONE)

    // Update column stats for join keys.
    val joinedColStat1 = ColumnStat(distinctCount = Some(2), min = Some(1), max = Some(2),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))
    val joinedColStat2 = ColumnStat(distinctCount = Some(2), min = Some(2), max = Some(3),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))

    val expectedStats = Statistics(
      sizeInBytes = 2 * (8 + 4 * 4),
      rowCount = Some(2),
      attributeStats = AttributeMap(
        Seq(nameToAttr("key-1-2") -> joinedColStat1, nameToAttr("key-1-2") -> joinedColStat1,
          nameToAttr("key-2-4") -> joinedColStat2, nameToAttr("key-2-3") -> joinedColStat2)))
    assert(join.stats == expectedStats)
  }

  test("left outer join") {
    // table2 (key-1-2 int, key-2-4 int): (1, 2), (2, 3), (2, 4)
    // table3 (key-1-2 int, key-2-3 int): (1, 2), (2, 3)
    val join = Join(table3, table2, LeftOuter,
      Some(EqualTo(nameToAttr("key-2-3"), nameToAttr("key-2-4"))), JoinHint.NONE)
    val joinedColStat = ColumnStat(distinctCount = Some(2), min = Some(2), max = Some(3),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))

    val expectedStats = Statistics(
      sizeInBytes = 2 * (8 + 4 * 4),
      rowCount = Some(2),
      // Keep the column stat from left side unchanged.
      attributeStats = AttributeMap(
        Seq(nameToColInfo("key-1-2"), nameToColInfo("key-2-3"),
          nameToColInfo("key-1-2"), nameToAttr("key-2-4") -> joinedColStat)))
    assert(join.stats == expectedStats)
  }

  test("right outer join") {
    // table2 (key-1-2 int, key-2-4 int): (1, 2), (2, 3), (2, 4)
    // table3 (key-1-2 int, key-2-3 int): (1, 2), (2, 3)
    val join = Join(table2, table3, RightOuter,
      Some(EqualTo(nameToAttr("key-2-4"), nameToAttr("key-2-3"))), JoinHint.NONE)
    val joinedColStat = ColumnStat(distinctCount = Some(2), min = Some(2), max = Some(3),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))

    val expectedStats = Statistics(
      sizeInBytes = 2 * (8 + 4 * 4),
      rowCount = Some(2),
      // Keep the column stat from right side unchanged.
      attributeStats = AttributeMap(
        Seq(nameToColInfo("key-1-2"), nameToAttr("key-2-4") -> joinedColStat,
          nameToColInfo("key-1-2"), nameToColInfo("key-2-3"))))
    assert(join.stats == expectedStats)
  }

  test("full outer join") {
    // table2 (key-1-2 int, key-2-4 int): (1, 2), (2, 3), (2, 4)
    // table3 (key-1-2 int, key-2-3 int): (1, 2), (2, 3)
    val join = Join(table2, table3, FullOuter,
      Some(EqualTo(nameToAttr("key-2-4"), nameToAttr("key-2-3"))), JoinHint.NONE)

    val expectedStats = Statistics(
      sizeInBytes = 3 * (8 + 4 * 4),
      rowCount = Some(3),
      // Keep the column stat from both sides unchanged.
      attributeStats = AttributeMap(Seq(nameToColInfo("key-1-2"), nameToColInfo("key-2-4"),
        nameToColInfo("key-1-2"), nameToColInfo("key-2-3"))))
    assert(join.stats == expectedStats)
  }

  test("left semi/anti join") {
    // table2 (key-1-2 int, key-2-4 int): (1, 2), (2, 3), (2, 4)
    // table3 (key-1-2 int, key-2-3 int): (1, 2), (2, 3)
    Seq(LeftSemi, LeftAnti).foreach { jt =>
      val join = Join(table2, table3, jt,
        Some(EqualTo(nameToAttr("key-2-4"), nameToAttr("key-2-3"))), JoinHint.NONE)
      // For now we just propagate the statistics from left side for left semi/anti join.
      val expectedStats = Statistics(
        sizeInBytes = 3 * (8 + 4 * 2),
        rowCount = Some(3),
        attributeStats = AttributeMap(Seq(nameToColInfo("key-1-2"), nameToColInfo("key-2-4"))))
      assert(join.stats == expectedStats)
    }
  }

  test("left semi join by the distinct counts of its keys") {
    def table(rows: Int, cols: (String, Int)*): StatsTestPlan = {
      val stats = cols.map { case (name, ndv) =>
        (AttributeReference(name, IntegerType)(): Attribute) -> ColumnStat(
          distinctCount = Some(ndv), min = Some(1), max = Some(ndv), nullCount = Some(10),
          avgLen = Some(4), maxLen = Some(4))
      }
      StatsTestPlan(outputList = stats.map(_._1), rowCount = rows,
        attributeStats = AttributeMap(stats))
    }
    def semi(left: StatsTestPlan, right: StatsTestPlan, keys: (Int, Int)*): Join = {
      val condition = keys.map { case (l, r) =>
        EqualTo(left.output(l), right.output(r)): Expression
      }.reduce(And(_, _))
      Join(left, right, LeftSemi, Some(condition), JoinHint.NONE)
    }
    val fact = table(100000, "f_date" -> 2000, "f_item" -> 5000, "f_other" -> 50)
    val dates = table(7, "d_date" -> 7, "d_x" -> 3)
    val items = table(20000, "i_item" -> 20000)

    withSQLConf(SQLConf.CBO_SEMI_JOIN_SELECTIVITY_ENABLED.key -> "true") {
      // 7 of the 2000 dates
      val join = semi(fact, dates, 0 -> 0)
      assert(join.stats.rowCount.contains(BigInt(350)))
      val key = join.stats.attributeStats(fact.output(0))
      assert(key.distinctCount.contains(BigInt(7)) && key.nullCount.contains(BigInt(0)))
      // the other columns are scaled with the rows
      assert(join.stats.attributeStats(fact.output(2)).distinctCount.exists(_ <= 50))
      assert(join.stats.attributeStats(fact.output(2)).nullCount.contains(BigInt(1)))
      // the right side has every key value: all rows stay
      assert(semi(fact, items, 1 -> 0).stats.rowCount.contains(BigInt(100000)))
      // two key pairs: the most selective one
      val both = table(7, "d_date" -> 7, "i_item" -> 7)
      assert(semi(fact, both, 0 -> 0, 1 -> 1).stats.rowCount.contains(BigInt(140)))
      // an empty right side keeps nothing
      val empty = table(0, "d_date" -> 0)
      assert(semi(fact, empty, 0 -> 0).stats.rowCount.contains(BigInt(0)))
      // a left anti join is not changed
      val anti = Join(fact, dates, LeftAnti,
        Some(EqualTo(fact.output(0), dates.output(0))), JoinHint.NONE)
      assert(anti.stats.rowCount.contains(BigInt(100000)))
      // no equi-key: not changed
      val nonEqui = Join(fact, dates, LeftSemi,
        Some(LessThan(fact.output(0), dates.output(0))), JoinHint.NONE)
      assert(nonEqui.stats.rowCount.contains(BigInt(100000)))
    }
    withSQLConf(SQLConf.CBO_SEMI_JOIN_SELECTIVITY_ENABLED.key -> "false") {
      assert(semi(fact, dates, 0 -> 0).stats.rowCount.contains(BigInt(100000)))
    }
  }

  test("inner join condition beyond the equi-join keys") {
    def col(name: String, ndv: Int, min: Int, max: Int): (Attribute, ColumnStat) =
      (AttributeReference(name, IntegerType)(): Attribute) -> ColumnStat(
        distinctCount = Some(ndv), min = Some(min), max = Some(max), nullCount = Some(0),
        avgLen = Some(4), maxLen = Some(4))
    def table(rows: Int, cols: (Attribute, ColumnStat)*): StatsTestPlan = StatsTestPlan(
      outputList = cols.map(_._1), rowCount = rows, attributeStats = AttributeMap(cols))
    val sales = table(1000, col("s_item", 100, 1, 100), col("s_qty", 100, 1, 100))
    val stock = table(5000, col("i_item", 100, 1, 100), col("i_qty", 10, 1, 10))
    val keys = EqualTo(sales.output(0), stock.output(0))
    def rows(joinType: JoinType, condition: Expression): Option[BigInt] =
      Join(sales, stock, joinType, Some(condition), JoinHint.NONE).stats.rowCount

    // 1000 * 5000 / 100 rows by the keys
    withSQLConf(SQLConf.CBO_JOIN_RESIDUAL_SELECTIVITY_ENABLED.key -> "true") {
      assert(rows(Inner, keys).contains(BigInt(50000)))
      // a column of one side compared with a literal: 1 of the 10 quantities
      assert(rows(Inner, And(keys, EqualTo(stock.output(1), Literal(3))))
        .contains(BigInt(5000)))
      // columns of both sides compared with each other: fewer rows than by the keys alone
      val both = rows(Inner, And(keys, LessThan(stock.output(1), sales.output(1)))).get
      assert(both > 0 && both < 50000)
      // no equi-join key at all: fewer rows than the cartesian product
      val nonEqui = rows(Inner, LessThan(stock.output(1), sales.output(1))).get
      assert(nonEqui > 0 && nonEqui < BigInt(1000) * 5000)
      // two columns with the same value range that must differ: every row stays
      val orders1 = table(1000, col("o_number", 100, 1, 100), col("o_warehouse", 5, 1, 5))
      val orders2 = table(1000, col("o_number", 100, 1, 100), col("o_warehouse", 5, 1, 5))
      val differ = Join(orders1, orders2, Inner, Some(And(
        EqualTo(orders1.output(0), orders2.output(0)),
        Not(EqualTo(orders1.output(1), orders2.output(1))))), JoinHint.NONE)
      assert(differ.stats.rowCount.contains(BigInt(10000)))
      // a condition that cannot be estimated keeps every row
      assert(rows(Inner, And(keys, EqualTo(Rand(1), Literal(0.5d)))).contains(BigInt(50000)))
      // outer joins are not changed
      assert(rows(LeftOuter, And(keys, EqualTo(stock.output(1), Literal(3))))
        .contains(BigInt(50000)))
    }
    withSQLConf(SQLConf.CBO_JOIN_RESIDUAL_SELECTIVITY_ENABLED.key -> "false") {
      assert(rows(Inner, And(keys, EqualTo(stock.output(1), Literal(3))))
        .contains(BigInt(50000)))
    }
  }

  test("join estimated from the key values the two tables have in common") {
    def sketchOf(values: Iterable[String]): Array[Byte] = {
      val sketch = UpdateSketch.builder().setLogNominalEntries(12).build()
      values.foreach(sketch.update)
      sketch.compact().toByteArray
    }
    def column(name: String, ndv: Int, dataType: DataType = IntegerType)
      : (Attribute, ColumnStat) = (AttributeReference(name, dataType)(): Attribute) ->
        ColumnStat(distinctCount = Some(ndv), min = Some(if (dataType == LongType) 0L else 0),
          max = Some(if (dataType == LongType) 100000L else 100000), nullCount = Some(0),
          avgLen = Some(4), maxLen = Some(4))
    def rows(left: LogicalPlan, right: LogicalPlan, keys: (Int, Int)*): BigInt = {
      val condition = keys.map { case (l, r) =>
        EqualTo(left.output(l), right.output(r)): Expression
      }.reduce(And(_, _))
      Join(left, right, Inner, Some(condition), JoinHint.NONE).stats.rowCount.get
    }
    // customers 0..9999 with items 0..99 on the left; the right table varies
    val left = SketchedTestPlan(Seq(column("l_cust", 10000), column("l_item", 100)), 100000,
      Seq(Seq(0) -> sketchOf((0 until 10000).map(_.toString)),
        Seq(0, 1) -> sketchOf((0 until 100000).map(i => s"${i % 10000}-${i % 100}"))))
    def right(customers: scala.Range, pairs: Iterable[String], dataType: DataType = IntegerType)
      : SketchedTestPlan = SketchedTestPlan(
        Seq(column("r_cust", customers.size, dataType), column("r_item", 100)), 50000,
        Seq(Seq(0) -> sketchOf(customers.map(_.toString)), Seq(0, 1) -> sketchOf(pairs)))
    val contained = right(0 until 1000, Nil)
    val half = right(5000 until 15000, Nil)
    val disjoint = right(20000 until 30000, Nil)

    // by distinct counts: 100000 * 50000 / max(V(l_cust), V(r_cust))
    assert(rows(left, contained, 0 -> 0) == BigInt(500000))
    assert(rows(left, half, 0 -> 0) == BigInt(500000))
    withSQLConf(SQLConf.CBO_JOIN_KEY_OVERLAP_ENABLED.key -> "true") {
      // every customer of the right table exists on the left: unchanged
      assert(rows(left, contained, 0 -> 0) == BigInt(500000))
      // half of them do: about half the rows, a little more as the bound is an upper one
      val halfRows = rows(left, half, 0 -> 0)
      assert(halfRows > 240000 && halfRows < 320000)
      // none do: a few rows, never zero
      val disjointRows = rows(left, disjoint, 0 -> 0)
      assert(disjointRows > 0 && disjointRows < 20000)
      // keys of different types have different sketches: unchanged
      assert(rows(left, right(20000 until 30000, Nil, LongType), 0 -> 0) == BigInt(500000))
      // a table without sketches: unchanged
      val plain = StatsTestPlan(disjoint.output, 50000, disjoint.attributeStats)
      assert(rows(left, plain, 0 -> 0) == BigInt(500000))
      // two keys: the customers and the items are the same on both sides, but only 1000 of
      // the left table's 10000 (customer, item) combinations are among the 50000 of the right
      // table. Each has 10 rows on the left and one on the right: 10000 rows.
      val pairs = (0 until 50000).map(i => if (i < 1000) s"${i % 10000}-${i % 100}" else s"x$i")
      val unrelated = right(0 until 10000, pairs)
      // a tenth of the 500000 rows by the distinct counts of one key
      val byOneKey = rows(left, unrelated, 0 -> 0, 1 -> 1)
      assert(byOneKey > 45000 && byOneKey < 70000)
      // the key pairs in the other order find the same sketches
      assert(rows(left, unrelated, 1 -> 1, 0 -> 0) == byOneKey)
      // a tenth of the 100000 rows by the distinct counts of the combinations
      withSQLConf(SQLConf.CBO_JOIN_COLUMN_GROUP_NDV_ENABLED.key -> "true") {
        val byTuple = rows(left.copy(groups = Seq(Seq(0, 1) -> BigInt(10000))),
          unrelated.copy(groups = Seq(Seq(0, 1) -> BigInt(50000))), 0 -> 0, 1 -> 1)
        assert(byTuple > 9000 && byTuple < 14000)
      }
    }
    withSQLConf(SQLConf.CBO_JOIN_KEY_OVERLAP_ENABLED.key -> "true") {
      // a foreign key into a filtered dimension: the table has all 10000 customers, 100 are
      // left after a filter. Every customer of the left table exists in the dimension, so the
      // estimate stays 100000 * 100 / max(10000, 100)
      val dimension = SketchedTestPlan(Seq(column("c_id", 10000), column("c_flag", 100)), 10000,
        Seq(Seq(0) -> sketchOf((0 until 10000).map(_.toString))))
      val filtered = Filter(EqualTo(dimension.output(1), Literal(7)), dimension)
      assert(filtered.stats.rowCount.contains(BigInt(100)))
      assert(rows(left, filtered, 0 -> 0) == BigInt(1000))
    }
    withSQLConf(SQLConf.CBO_JOIN_KEY_OVERLAP_ENABLED.key -> "false") {
      assert(rows(left, disjoint, 0 -> 0) == BigInt(500000))
    }
  }

  test("test join keys of different types") {
    /** Columns in a table with only one row */
    def genColumnData: mutable.LinkedHashMap[Attribute, ColumnStat] = {
      val dec = Decimal("1.000000000000000000")
      val date = DateTimeUtils.fromJavaDate(Date.valueOf("2016-05-08"))
      val timestamp = DateTimeUtils.fromJavaTimestamp(Timestamp.valueOf("2016-05-08 00:00:01"))
      mutable.LinkedHashMap[Attribute, ColumnStat](
        AttributeReference("cbool", BooleanType)() -> ColumnStat(distinctCount = Some(1),
          min = Some(false), max = Some(false),
          nullCount = Some(0), avgLen = Some(1), maxLen = Some(1)),
        AttributeReference("cbyte", ByteType)() -> ColumnStat(distinctCount = Some(1),
          min = Some(1.toByte), max = Some(1.toByte),
          nullCount = Some(0), avgLen = Some(1), maxLen = Some(1)),
        AttributeReference("cshort", ShortType)() -> ColumnStat(distinctCount = Some(1),
          min = Some(1.toShort), max = Some(1.toShort),
          nullCount = Some(0), avgLen = Some(2), maxLen = Some(2)),
        AttributeReference("cint", IntegerType)() -> ColumnStat(distinctCount = Some(1),
          min = Some(1), max = Some(1),
          nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
        AttributeReference("clong", LongType)() -> ColumnStat(distinctCount = Some(1),
          min = Some(1L), max = Some(1L),
          nullCount = Some(0), avgLen = Some(8), maxLen = Some(8)),
        AttributeReference("cdouble", DoubleType)() -> ColumnStat(distinctCount = Some(1),
          min = Some(1.0), max = Some(1.0),
          nullCount = Some(0), avgLen = Some(8), maxLen = Some(8)),
        AttributeReference("cfloat", FloatType)() -> ColumnStat(distinctCount = Some(1),
          min = Some(1.0f), max = Some(1.0f),
          nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
        AttributeReference("cdec", DecimalType.SYSTEM_DEFAULT)() -> ColumnStat(
          distinctCount = Some(1), min = Some(dec), max = Some(dec),
          nullCount = Some(0), avgLen = Some(16), maxLen = Some(16)),
        AttributeReference("cstring", StringType)() -> ColumnStat(distinctCount = Some(1),
          min = None, max = None, nullCount = Some(0), avgLen = Some(3), maxLen = Some(3)),
        AttributeReference("cbinary", BinaryType)() -> ColumnStat(distinctCount = Some(1),
          min = None, max = None, nullCount = Some(0), avgLen = Some(3), maxLen = Some(3)),
        AttributeReference("cdate", DateType)() -> ColumnStat(distinctCount = Some(1),
          min = Some(date), max = Some(date),
          nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
        AttributeReference("ctimestamp", TimestampType)() -> ColumnStat(distinctCount = Some(1),
          min = Some(timestamp), max = Some(timestamp),
          nullCount = Some(0), avgLen = Some(8), maxLen = Some(8))
      )
    }

    val columnInfo1 = genColumnData
    val columnInfo2 = genColumnData
    val table1 = StatsTestPlan(
      outputList = columnInfo1.keys.toSeq,
      rowCount = 1,
      attributeStats = AttributeMap(columnInfo1.toSeq))
    val table2 = StatsTestPlan(
      outputList = columnInfo2.keys.toSeq,
      rowCount = 1,
      attributeStats = AttributeMap(columnInfo2.toSeq))
    val joinKeys = table1.output.zip(table2.output)
    joinKeys.foreach { case (key1, key2) =>
      withClue(s"For data type ${key1.dataType}") {
        // All values in two tables are the same, so column stats after join are also the same.
        val join = Join(Project(Seq(key1), table1), Project(Seq(key2), table2), Inner,
          Some(EqualTo(key1, key2)), JoinHint.NONE)
        val expectedStats = Statistics(
          sizeInBytes = 1 * (8 + 2 * getColSize(key1, columnInfo1(key1))),
          rowCount = Some(1),
          attributeStats = AttributeMap(Seq(key1 -> columnInfo1(key1), key2 -> columnInfo1(key1))))
        assert(join.stats == expectedStats)
      }
    }
  }

  test("join with null column") {
    val (nullColumn, nullColStat) = (attr("cnull"),
      ColumnStat(distinctCount = Some(0), min = None, max = None,
        nullCount = Some(1), avgLen = Some(4), maxLen = Some(4)))
    val nullTable = StatsTestPlan(
      outputList = Seq(nullColumn),
      rowCount = 1,
      attributeStats = AttributeMap(Seq(nullColumn -> nullColStat)))
    val join = Join(table1, nullTable, Inner,
      Some(EqualTo(nameToAttr("key-1-5"), nullColumn)), JoinHint.NONE)
    val expectedStats = Statistics(
      sizeInBytes = 1,
      rowCount = Some(0),
      attributeStats = AttributeMap(Nil))
    assert(join.stats == expectedStats)
  }

  test("SPARK-33018 Fix estimate statistics issue if child has 0 bytes") {
    case class MyStatsTestPlan(
        outputList: Seq[Attribute],
        sizeInBytes: BigInt) extends LeafNode {
      override def output: Seq[Attribute] = outputList
      override def computeStats(): Statistics = Statistics(sizeInBytes = sizeInBytes)
    }

    val left = MyStatsTestPlan(
      outputList = Seq("key-1-2", "key-2-4").map(nameToAttr),
      sizeInBytes = BigInt(100))

    val right = MyStatsTestPlan(
      outputList = Seq("key-1-2", "key-2-3").map(nameToAttr),
      sizeInBytes = BigInt(0))

    val join = Join(left, right, LeftOuter,
      Some(EqualTo(nameToAttr("key-2-4"), nameToAttr("key-2-3"))), JoinHint.NONE)

    assert(join.stats == Statistics(sizeInBytes = 100))
  }
  test("composite join key: joint NDV of a column group replaces the most selective key") {
    def intStat(ndv: Long, max: Int): ColumnStat = ColumnStat(distinctCount = Some(ndv),
      min = Some(1), max = Some(max), nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))
    val fItem = attr("f_item")
    val fTicket = attr("f_ticket")
    val rItem = attr("r_item")
    val rTicket = attr("r_ticket")
    // A fact with a composite primary key (item, ticket) and returns referencing it: every
    // return row matches exactly one fact row, so the true join size is 100.
    def fact(groups: Seq[(AttributeSet, BigInt)]): StatsTestPlan = StatsTestPlan(
      outputList = Seq(fItem, fTicket), rowCount = 1000,
      attributeStats = AttributeMap(Seq(fItem -> intStat(10, 10), fTicket -> intStat(100, 100))),
      columnGroupNdv = groups)
    def returns(groups: Seq[(AttributeSet, BigInt)]): StatsTestPlan = StatsTestPlan(
      outputList = Seq(rItem, rTicket), rowCount = 100,
      attributeStats = AttributeMap(Seq(rItem -> intStat(10, 10), rTicket -> intStat(50, 100))),
      columnGroupNdv = groups)
    def joinRows(f: LogicalPlan, r: LogicalPlan): BigInt = {
      val cond = And(EqualTo(fItem, rItem), EqualTo(fTicket, rTicket))
      Join(f, r, Inner, Some(cond), JoinHint.NONE).stats.rowCount.get
    }
    val factGroup = Seq(AttributeSet(Seq(fItem, fTicket)) -> BigInt(1000))
    val returnsGroup = Seq(AttributeSet(Seq(rItem, rTicket)) -> BigInt(100))

    withSQLConf(SQLConf.CBO_JOIN_COLUMN_GROUP_NDV_ENABLED.key -> "true") {
      // Without groups: the most selective single key, 1000 * 100 / 100.
      assert(joinRows(fact(Nil), returns(Nil)) == 1000)
      // Both sides known: 1000 * 100 / max(1000, 100).
      assert(joinRows(fact(factGroup), returns(returnsGroup)) == 100)
      // One side known; the other uses its largest single-key NDV (50): 1000 * 100 / 1000.
      assert(joinRows(fact(factGroup), returns(Nil)) == 100)
      // An operator between the relation and the join does not hide the group.
      val projected = Project(Seq(fItem, fTicket), fact(factGroup))
      assert(joinRows(projected, returns(returnsGroup)) == 100)
      // A group covering only some keys is scaled by the other keys' NDVs, capped at the row
      // count: min(100 * 10, 1000) = 1000, so 1000 * 100 / 1000.
      val partial = Seq(AttributeSet(Seq(fTicket)) -> BigInt(100))
      assert(joinRows(fact(partial), returns(Nil)) == 100)
      // Never raises the estimate above the single-key one.
      val tiny = Seq(AttributeSet(Seq(fItem, fTicket)) -> BigInt(5))
      val tinyR = Seq(AttributeSet(Seq(rItem, rTicket)) -> BigInt(5))
      assert(joinRows(fact(tiny), returns(tinyR)) == 1000)
    }
    // Off by default: the most selective single key.
    assert(joinRows(fact(factGroup), returns(returnsGroup)) == 1000)
  }
}

/** A table with statistics and with sketches of some of its keys, by output column positions. */
case class SketchedTestPlan(
    columns: Seq[(Attribute, ColumnStat)],
    rowCount: BigInt,
    sketches: Seq[(Seq[Int], Array[Byte])],
    groups: Seq[(Seq[Int], BigInt)] = Nil) extends LeafNode with ProvidesKeySketches {
  override def output: Seq[Attribute] = columns.map(_._1)
  def attributeStats: AttributeMap[ColumnStat] = AttributeMap(columns)
  override def computeStats(): Statistics = Statistics(
    sizeInBytes = Int.MaxValue, rowCount = Some(rowCount), attributeStats = attributeStats,
    columnGroupNdv = groups.map { case (key, ndv) => AttributeSet(key.map(output)) -> ndv })
  override def keySketch(attributes: Seq[Attribute]): Option[Array[Byte]] = {
    val positions = attributes.map(a => output.indexWhere(_.exprId == a.exprId))
    sketches.collectFirst { case (key, sketch) if key == positions => sketch }
  }
}
