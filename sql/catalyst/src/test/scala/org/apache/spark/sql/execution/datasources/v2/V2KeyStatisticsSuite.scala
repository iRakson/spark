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

package org.apache.spark.sql.execution.datasources.v2

import java.util.{Arrays, List => JList, Map => JMap, OptionalLong}

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, AttributeSet}
import org.apache.spark.sql.connector.read.{Scan, Statistics => V2Statistics, SupportsReportStatistics}
import org.apache.spark.sql.types.{IntegerType, StructType}

class V2KeyStatisticsSuite extends SparkFunSuite {

  /** Statistics of a source that also reports column groups and key sketches. */
  private class KeyStatistics extends V2Statistics {
    var sketchReads = 0
    override def sizeInBytes(): OptionalLong = OptionalLong.of(100L)
    override def numRows(): OptionalLong = OptionalLong.of(10L)
    def columnGroupDistinctCounts(): JMap[JList[String], java.lang.Long] = {
      val groups = new java.util.HashMap[JList[String], java.lang.Long]()
      groups.put(Arrays.asList("A", "b"), 7L)
      groups.put(Arrays.asList("a", "missing"), 9L)
      groups
    }
    def keySketch(columns: JList[String]): Array[Byte] = {
      sketchReads += 1
      if (columns == Arrays.asList("a", "b")) Array[Byte](1, 2, 3) else null
    }
  }

  private class StatisticsScan(statistics: V2Statistics) extends Scan
      with SupportsReportStatistics {
    var estimates = 0
    override def readSchema(): StructType = new StructType()
    override def estimateStatistics(): V2Statistics = {
      estimates += 1
      statistics
    }
  }

  private val a = AttributeReference("a", IntegerType)()
  private val b = AttributeReference("b", IntegerType)()

  test("column group distinct counts of a source") {
    val stats = DataSourceV2Relation.transformV2Stats(new KeyStatistics, None, 1L, Seq(a, b))
    // the group with a column that is not read is left out
    assert(stats.columnGroupNdv == Seq(AttributeSet(Seq(a, b)) -> BigInt(7)))
    assert(DataSourceV2Relation.transformV2Stats(new KeyStatistics, None, 1L, Seq(a))
      .columnGroupNdv.isEmpty)
  }

  test("a source without column groups or key sketches") {
    val plain = new V2Statistics {
      override def sizeInBytes(): OptionalLong = OptionalLong.of(100L)
      override def numRows(): OptionalLong = OptionalLong.of(10L)
    }
    assert(DataSourceV2Relation.transformV2Stats(plain, None, 1L, Seq(a, b))
      .columnGroupNdv.isEmpty)
    assert(V2KeyStatistics.keySketch(new StatisticsScan(plain), Seq("a")).isEmpty)
    assert(V2KeyStatistics.keySketch(new Scan {
      override def readSchema(): StructType = new StructType()
    }, Seq("a")).isEmpty)
  }

  test("key sketches are read once per scan and key") {
    val statistics = new KeyStatistics
    val scan = new StatisticsScan(statistics)
    assert(V2KeyStatistics.keySketch(scan, Seq("a", "b"))
      .exists(_.sameElements(Array[Byte](1, 2, 3))))
    assert(V2KeyStatistics.keySketch(scan, Seq("A", "B")).isDefined)
    assert(V2KeyStatistics.keySketch(scan, Seq("b", "a")).isEmpty)
    assert(V2KeyStatistics.keySketch(scan, Seq("b", "a")).isEmpty)
    assert(scan.estimates == 1)
    assert(statistics.sketchReads == 2)
  }
}
