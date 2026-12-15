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

import org.apache.spark.sql.catalyst.expressions.{AttributeMap, AttributeReference}
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.catalyst.plans.logical
import org.apache.spark.sql.catalyst.plans.logical.{ColumnStat, Union}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

class UnionEstimationSuite extends StatsEstimationTestBase with SQLHelper {

  test("test row size estimation") {
    val attrInt = AttributeReference("cint", IntegerType)()

    val sz = Some(BigInt(1024))
    val child1 = StatsTestPlan(
      outputList = Seq(attrInt),
      rowCount = 2,
      attributeStats = AttributeMap(Nil),
      size = sz)

    val child2 = StatsTestPlan(
      outputList = Seq(attrInt),
      rowCount = 2,
      attributeStats = AttributeMap(Nil),
      size = sz)

    val union = Union(Seq(child1, child2))
    val expectedStats = logical.Statistics(sizeInBytes = 2 * 1024, rowCount = Some(4))
    assert(union.stats === expectedStats)
  }

  test("col stats estimation") {
    val sz = Some(BigInt(1024))

    val attrInt = AttributeReference("cint", IntegerType)()
    val attrDouble = AttributeReference("cdouble", DoubleType)()
    val attrShort = AttributeReference("cshort", ShortType)()
    val attrLong = AttributeReference("clong", LongType)()
    val attrByte = AttributeReference("cbyte", ByteType)()
    val attrFloat = AttributeReference("cfloat", FloatType)()
    val attrDecimal = AttributeReference("cdecimal", DecimalType(5, 4))()
    val attrDate = AttributeReference("cdate", DateType)()
    val attrTimestamp = AttributeReference("ctimestamp", TimestampType)()
    val attrTimestampNTZ = AttributeReference("ctimestamp_ntz", TimestampNTZType)()
    val attrYMInterval = AttributeReference("cyminterval", YearMonthIntervalType())()
    val attrDTInterval = AttributeReference("cdtinterval", DayTimeIntervalType())()

    val s1 = 1.toShort
    val s2 = 4.toShort
    val b1 = 1.toByte
    val b2 = 4.toByte
    val columnInfo = AttributeMap(
      Seq(
        attrInt -> ColumnStat(
          distinctCount = Some(2),
          min = Some(1),
          max = Some(4),
          nullCount = Some(1),
          avgLen = Some(4),
          maxLen = Some(4)),
        attrDouble -> ColumnStat(
          distinctCount = Some(2),
          min = Some(5.0),
          max = Some(4.0),
          nullCount = Some(2),
          avgLen = Some(4),
          maxLen = Some(4)),
        attrShort -> ColumnStat(min = Some(s1), max = Some(s2)),
        attrLong -> ColumnStat(min = Some(1L), max = Some(4L)),
        attrByte -> ColumnStat(min = Some(b1), max = Some(b2)),
        attrFloat -> ColumnStat(min = Some(1.1f), max = Some(4.1f)),
        attrDecimal -> ColumnStat(min = Some(Decimal(13.5)), max = Some(Decimal(19.5))),
        attrDate -> ColumnStat(min = Some(1), max = Some(4)),
        attrTimestamp -> ColumnStat(min = Some(1L), max = Some(4L)),
        attrTimestampNTZ -> ColumnStat(min = Some(1L), max = Some(4L)),
        attrYMInterval -> ColumnStat(min = Some(2), max = Some(5)),
        attrDTInterval -> ColumnStat(min = Some(2L), max = Some(5L))))

    val s3 = 2.toShort
    val s4 = 6.toShort
    val b3 = 2.toByte
    val b4 = 6.toByte
    val columnInfo1: AttributeMap[ColumnStat] = AttributeMap(
      Seq(
        AttributeReference("cint1", IntegerType)() -> ColumnStat(
          distinctCount = Some(2),
          min = Some(3),
          max = Some(6),
          nullCount = Some(1),
          avgLen = Some(8),
          maxLen = Some(8)),
        AttributeReference("cdouble1", DoubleType)() -> ColumnStat(
          distinctCount = Some(2),
          min = Some(2.0),
          max = Some(7.0),
          nullCount = Some(2),
          avgLen = Some(8),
          maxLen = Some(8)),
        AttributeReference("cshort1", ShortType)() -> ColumnStat(min = Some(s3), max = Some(s4)),
        AttributeReference("clong1", LongType)() -> ColumnStat(min = Some(2L), max = Some(6L)),
        AttributeReference("cbyte1", ByteType)() -> ColumnStat(min = Some(b3), max = Some(b4)),
        AttributeReference("cfloat1", FloatType)() -> ColumnStat(
          min = Some(2.2f),
          max = Some(6.1f)),
        AttributeReference("cdecimal1", DecimalType(5, 4))() -> ColumnStat(
          min = Some(Decimal(14.5)),
          max = Some(Decimal(19.9))),
        AttributeReference("cdate1", DateType)() -> ColumnStat(min = Some(3), max = Some(6)),
        AttributeReference("ctimestamp1", TimestampType)() -> ColumnStat(
          min = Some(3L),
          max = Some(6L)),
        AttributeReference("ctimestamp_ntz1", TimestampNTZType)() -> ColumnStat(
          min = Some(3L),
          max = Some(6L)),
        AttributeReference("cymtimestamp1", YearMonthIntervalType())() -> ColumnStat(
          min = Some(4),
          max = Some(8)),
        AttributeReference("cdttimestamp1", DayTimeIntervalType())() -> ColumnStat(
          min = Some(4L),
          max = Some(8L))))

    val child1 = StatsTestPlan(
      outputList = columnInfo.keys.toSeq.sortWith(_.exprId.id < _.exprId.id),
      rowCount = 2,
      attributeStats = columnInfo,
      size = sz)

    val child2 = StatsTestPlan(
      outputList = columnInfo1.keys.toSeq.sortWith(_.exprId.id < _.exprId.id),
      rowCount = 2,
      attributeStats = columnInfo1,
      size = sz)

    val union = Union(Seq(child1, child2))

    val expectedStats = logical.Statistics(
      sizeInBytes = 2 * 1024,
      rowCount = Some(4),
      attributeStats = AttributeMap(
        Seq(
          attrInt -> ColumnStat(
            distinctCount = Some(2), min = Some(1), max = Some(6), nullCount = Some(2)),
          attrDouble -> ColumnStat(
            distinctCount = Some(2), min = Some(2.0), max = Some(7.0), nullCount = Some(4)),
          attrShort -> ColumnStat(min = Some(s1), max = Some(s4)),
          attrLong -> ColumnStat(min = Some(1L), max = Some(6L)),
          attrByte -> ColumnStat(min = Some(b1), max = Some(b4)),
          attrFloat -> ColumnStat(min = Some(1.1f), max = Some(6.1f)),
          attrDecimal -> ColumnStat(min = Some(Decimal(13.5)), max = Some(Decimal(19.9))),
          attrDate -> ColumnStat(min = Some(1), max = Some(6)),
          attrTimestamp -> ColumnStat(min = Some(1L), max = Some(6L)),
          attrTimestampNTZ -> ColumnStat(min = Some(1L), max = Some(6L)),
          attrYMInterval -> ColumnStat(min = Some(2), max = Some(8)),
          attrDTInterval -> ColumnStat(min = Some(2L), max = Some(8L)))))
    assert(union.stats === expectedStats)
  }

  test("col stats estimation when min max stats not present for one child") {
    val sz = Some(BigInt(1024))

    val attrInt = AttributeReference("cint", IntegerType)()

    val columnInfo = AttributeMap(
      Seq(
        attrInt -> ColumnStat(
          distinctCount = Some(2),
          min = Some(2),
          max = Some(2),
          nullCount = Some(0),
          avgLen = Some(4),
          maxLen = Some(4))))

    val columnInfo1 = AttributeMap(
      Seq(
        AttributeReference("cint1", IntegerType)() -> ColumnStat(
          distinctCount = Some(2),
          nullCount = Some(0),
          avgLen = Some(8),
          maxLen = Some(8))))

    val child1 = StatsTestPlan(
      outputList = columnInfo.keys.toSeq,
      rowCount = 2,
      attributeStats = columnInfo,
      size = sz)

    val child2 = StatsTestPlan(
      outputList = columnInfo1.keys.toSeq,
      rowCount = 2,
      attributeStats = columnInfo1,
      size = sz)

    val union = Union(Seq(child1, child2))

    // Only nullCount and distinctCount are present (no min/max since child2 lacks them)
    val expectedStats = logical.Statistics(
      sizeInBytes = 2 * 1024,
      rowCount = Some(4),
      attributeStats = AttributeMap(
        Seq(attrInt -> ColumnStat(distinctCount = Some(2), nullCount = Some(0)))))
    assert(union.stats === expectedStats)
  }

  test("col stats estimation when null count stats are not present for one child") {
    val sz = Some(BigInt(1024))
    val attrInt = AttributeReference("cint", IntegerType)()
    val columnInfo = AttributeMap(
      Seq(
        attrInt -> ColumnStat(
          distinctCount = Some(2),
          min = Some(1),
          max = Some(2),
          nullCount = Some(2),
          avgLen = Some(4),
          maxLen = Some(4))))

    // No null count
    val columnInfo1 = AttributeMap(
      Seq(
        AttributeReference("cint1", IntegerType)() -> ColumnStat(
          distinctCount = Some(2),
          min = Some(3),
          max = Some(4),
          avgLen = Some(8),
          maxLen = Some(8))))

    val child1 = StatsTestPlan(
      outputList = columnInfo.keys.toSeq,
      rowCount = 2,
      attributeStats = columnInfo,
      size = sz)

    val child2 = StatsTestPlan(
      outputList = columnInfo1.keys.toSeq,
      rowCount = 2,
      attributeStats = columnInfo1,
      size = sz)

    val union = Union(Seq(child1, child2))

    // nullCount should not be present (child2 lacks it), but distinctCount and min/max should.
    val expectedStats = logical.Statistics(
      sizeInBytes = 2 * 1024,
      rowCount = Some(4),
      attributeStats = AttributeMap(
        Seq(attrInt -> ColumnStat(
          distinctCount = Some(2), min = Some(1), max = Some(4), nullCount = None))))
    assert(union.stats === expectedStats)
  }

  test("SPARK-56047: distinctCount propagated as max across children") {
    val sz = Some(BigInt(1024))
    val attrInt = AttributeReference("cint", IntegerType)()
    val columnInfo = AttributeMap(Seq(
      attrInt -> ColumnStat(distinctCount = Some(100), min = Some(1), max = Some(200),
        nullCount = Some(0))))
    val columnInfo1 = AttributeMap(Seq(
      AttributeReference("cint1", IntegerType)() -> ColumnStat(
        distinctCount = Some(200), min = Some(1), max = Some(300), nullCount = Some(0))))

    val child1 = StatsTestPlan(
      outputList = columnInfo.keys.toSeq, rowCount = 500,
      attributeStats = columnInfo, size = sz)
    val child2 = StatsTestPlan(
      outputList = columnInfo1.keys.toSeq, rowCount = 500,
      attributeStats = columnInfo1, size = sz)

    val union = Union(Seq(child1, child2))
    val unionStats = union.stats
    val keyStat = unionStats.attributeStats(union.output.head)
    assert(keyStat.distinctCount === Some(200),
      "distinctCount should be max(100, 200) = 200")
  }

  test("SPARK-56047: distinctCount omitted when one child lacks it") {
    val sz = Some(BigInt(1024))
    val attrInt = AttributeReference("cint", IntegerType)()
    val columnInfo = AttributeMap(Seq(
      attrInt -> ColumnStat(distinctCount = Some(100), min = Some(1), max = Some(200),
        nullCount = Some(0))))
    // No distinctCount
    val columnInfo1 = AttributeMap(Seq(
      AttributeReference("cint1", IntegerType)() -> ColumnStat(
        min = Some(1), max = Some(300), nullCount = Some(0))))

    val child1 = StatsTestPlan(
      outputList = columnInfo.keys.toSeq, rowCount = 500,
      attributeStats = columnInfo, size = sz)
    val child2 = StatsTestPlan(
      outputList = columnInfo1.keys.toSeq, rowCount = 500,
      attributeStats = columnInfo1, size = sz)

    val union = Union(Seq(child1, child2))
    val unionStats = union.stats
    val keyStat = unionStats.attributeStats(union.output.head)
    assert(keyStat.distinctCount.isEmpty,
      "distinctCount should be None when one child lacks it")
  }

  test("SPARK-56047: distinctCount capped by rowCount") {
    val sz = Some(BigInt(1024))
    val attrInt = AttributeReference("cint", IntegerType)()
    // distinctCount (500) > rowCount of union (6)
    val columnInfo = AttributeMap(Seq(
      attrInt -> ColumnStat(distinctCount = Some(500), min = Some(1), max = Some(1000),
        nullCount = Some(0))))
    val columnInfo1 = AttributeMap(Seq(
      AttributeReference("cint1", IntegerType)() -> ColumnStat(
        distinctCount = Some(300), min = Some(1), max = Some(1000), nullCount = Some(0))))

    val child1 = StatsTestPlan(
      outputList = columnInfo.keys.toSeq, rowCount = 3,
      attributeStats = columnInfo, size = sz)
    val child2 = StatsTestPlan(
      outputList = columnInfo1.keys.toSeq, rowCount = 3,
      attributeStats = columnInfo1, size = sz)

    val union = Union(Seq(child1, child2))
    val unionStats = union.stats
    assert(unionStats.rowCount === Some(6))
    val keyStat = unionStats.attributeStats(union.output.head)
    assert(keyStat.distinctCount === Some(6),
      "distinctCount should be capped at rowCount=6, not max(500,300)=500")
  }

  test("SPARK-56047: hasCountStats is true when both distinctCount and nullCount propagated") {
    val sz = Some(BigInt(1024))
    val attrInt = AttributeReference("cint", IntegerType)()
    val columnInfo = AttributeMap(Seq(
      attrInt -> ColumnStat(distinctCount = Some(10), min = Some(1), max = Some(20),
        nullCount = Some(1))))
    val columnInfo1 = AttributeMap(Seq(
      AttributeReference("cint1", IntegerType)() -> ColumnStat(
        distinctCount = Some(15), min = Some(1), max = Some(30), nullCount = Some(2))))

    val child1 = StatsTestPlan(
      outputList = columnInfo.keys.toSeq, rowCount = 100,
      attributeStats = columnInfo, size = sz)
    val child2 = StatsTestPlan(
      outputList = columnInfo1.keys.toSeq, rowCount = 100,
      attributeStats = columnInfo1, size = sz)

    val union = Union(Seq(child1, child2))
    val unionStats = union.stats
    val keyStat = unionStats.attributeStats(union.output.head)
    assert(keyStat.hasCountStats,
      "hasCountStats should be true when both distinctCount and nullCount are defined")
    assert(keyStat.distinctCount === Some(15))
    assert(keyStat.nullCount === Some(3))
  }

  test("distinct counts of a union's columns") {
    def child(rows: Int, stats: (AttributeReference, ColumnStat)*): StatsTestPlan = StatsTestPlan(
      outputList = stats.map(_._1), rowCount = rows, attributeStats = AttributeMap(stats),
      size = Some(BigInt(1024)))
    def intStat(ndv: Int, min: Int, max: Int): ColumnStat = ColumnStat(
      distinctCount = Some(ndv), min = Some(min), max = Some(max), nullCount = Some(0))
    def ndvOf(children: StatsTestPlan*): Option[BigInt] = {
      val union = Union(children)
      union.stats.attributeStats.get(union.output.head).flatMap(_.distinctCount)
    }
    def attr(name: String = "c"): AttributeReference = AttributeReference(name, IntegerType)()

    withSQLConf(SQLConf.CBO_UNION_NDV_ENABLED.key -> "true") {
      // the same range: the children share their values
      assert(ndvOf(child(5000, attr() -> intStat(1800, 1, 1800)),
        child(3000, attr() -> intStat(1700, 1, 1800))).contains(BigInt(1800)))
      // disjoint ranges add up
      assert(ndvOf(child(5000, attr() -> intStat(100, 1, 100)),
        child(3000, attr() -> intStat(50, 201, 250))).contains(BigInt(150)))
      // half of the second child's range lies in the first child's: 100 + 50 outside
      assert(ndvOf(child(5000, attr() -> intStat(100, 0, 100)),
        child(3000, attr() -> intStat(100, 50, 150))).contains(BigInt(150)))
      // three children, the result is at most the row count
      assert(ndvOf(child(10, attr() -> intStat(10, 1, 10)),
        child(10, attr() -> intStat(10, 11, 20)),
        child(10, attr() -> intStat(10, 21, 30))).contains(BigInt(30)))
      assert(ndvOf(child(3, attr() -> intStat(3, 1, 3)),
        child(2, attr() -> intStat(2, 1, 3))).contains(BigInt(3)))
      // no bounds (strings): one shared domain
      val s1 = AttributeReference("s", StringType)()
      val s2 = AttributeReference("s", StringType)()
      assert(ndvOf(child(100, s1 -> ColumnStat(distinctCount = Some(40), nullCount = Some(0))),
        child(100, s2 -> ColumnStat(distinctCount = Some(60), nullCount = Some(0))))
        .contains(BigInt(60)))
      // a child without a distinct count: none for the union
      assert(ndvOf(child(100, attr() -> intStat(10, 1, 10)),
        child(100, attr() -> ColumnStat(min = Some(1), max = Some(10), nullCount = Some(0))))
        .isEmpty)
      // null counts and bounds are still combined
      val union = Union(Seq(child(5000, attr() -> intStat(100, 1, 100)),
        child(3000, attr() -> intStat(50, 201, 250))))
      assert(union.stats.attributeStats(union.output.head) ==
        ColumnStat(distinctCount = Some(150), min = Some(1), max = Some(250), nullCount = Some(0)))
    }
    withSQLConf(SQLConf.CBO_UNION_NDV_ENABLED.key -> "false") {
      // the default estimate: the larger of the children's counts
      assert(ndvOf(child(5000, attr() -> intStat(100, 1, 100)),
        child(3000, attr() -> intStat(50, 201, 250))).contains(BigInt(100)))
    }
  }
}
