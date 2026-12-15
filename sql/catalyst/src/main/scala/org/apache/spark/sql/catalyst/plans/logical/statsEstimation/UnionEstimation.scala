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

package org.apache.spark.sql.catalyst.plans.logical.statsEstimation

import scala.util.Try

import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeMap}
import org.apache.spark.sql.catalyst.plans.logical.{ColumnStat, Statistics, Union}
import org.apache.spark.sql.catalyst.types.PhysicalDataType
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

/**
 * Estimate the number of output rows by doing the sum of output rows for each child of union,
 * and estimate column stats (min, max, nullCount, distinctCount) for each column from its
 * children. Min and max are computed as the overall min/max across children, nullCount is summed,
 * and distinctCount is estimated as the max across children (capped by total row count).
 */
object UnionEstimation {
  import EstimationUtils._

  private def createStatComparator(dt: DataType): (Any, Any) => Boolean = {
    PhysicalDataType.ordering(dt).lt _
  }

  private def isTypeSupported(dt: DataType): Boolean = dt match {
    case ByteType | IntegerType | ShortType | FloatType | LongType |
         DoubleType | DateType | _: DecimalType | TimestampType | TimestampNTZType |
         _: AnsiIntervalType => true
    case _ => false
  }

  def estimate(union: Union): Option[Statistics] = {
    val sizeInBytes = union.children.map(_.stats.sizeInBytes).sum
    val outputRows = if (rowCountsExist(union.children: _*)) {
      Some(union.children.map(_.stats.rowCount.get).sum)
    } else None
    val columnStats = AttributeMap(computeColumnStats(union, outputRows))
    val attributeStats = if (SQLConf.get.cboUnionNdvEnabled) {
      AttributeMap(columnStats.toSeq ++ computeDistinctCountStats(union, outputRows).map {
        case (attr, stat) =>
          attr -> columnStats.get(attr).map(_.copy(distinctCount = stat.distinctCount))
            .getOrElse(stat)
      })
    } else {
      columnStats
    }
    Some(Statistics(
      sizeInBytes = sizeInBytes,
      rowCount = outputRows,
      attributeStats = attributeStats))
  }

  /**
   * For each output column, compute min/max, nullCount, and distinctCount in a single pass.
   * Min and max are computed as the overall min/max across children (only for supported types),
   * nullCount is summed, and distinctCount is estimated as the max across children (capped by
   * outputRows).
   *
   * For UNION ALL, true distinctCount satisfies:
   *   max(dc_i) <= true_dc <= min(sum(dc_i), rowCount)
   * We use max as a lower-bound estimate. This may underestimate when branches have
   * disjoint values, but UNION ALL branches typically share overlapping values
   * (e.g. web_sales and catalog_sales reference the same date keys),
   * so max is a reasonable approximation in the common case.
   */
  private def computeColumnStats(
      union: Union,
      outputRows: Option[BigInt]): Seq[(Attribute, ColumnStat)] = {
    // For each child, look up the ColumnStat for each of its output attributes.
    // After transposing, maybeColStats(i) holds the ColumnStat (if available) contributed
    // by the i-th child for the current output column.
    union.output.zip(union.children.map(c => c.output.map(c.stats.attributeStats.get)).transpose)
      .flatMap {
        case (outputAttr, maybeColStats) =>
          val maybeMinMax: Option[(Any, Any)] = if (isTypeSupported(outputAttr.dataType)) {
            val statComparator = createStatComparator(outputAttr.dataType)
            val initial = maybeColStats.head
              .collect { case s if s.hasMinMaxStats => (s.min.get, s.max.get) }
            maybeColStats.tail.foldLeft(initial) {
              case (Some((minVal, maxVal)), Some(s)) if s.hasMinMaxStats =>
                Some((
                  if (statComparator(s.min.get, minVal)) s.min.get else minVal,
                  if (statComparator(maxVal, s.max.get)) s.max.get else maxVal
                ))
              case _ => None
            }
          } else None

          val maybeNullCount = maybeColStats.foldLeft(Option(BigInt(0))) {
            case (Some(total), Some(s)) => s.nullCount.map(total + _)
            case _ => None
          }

          val maybeDistinctCount = maybeColStats.foldLeft(Option(BigInt(0))) {
            case (Some(currentMax), Some(s)) => s.distinctCount.map(currentMax.max)
            case _ => None
          }
          // Cap distinctCount by outputRows if available
          val cappedDistinctCount = maybeDistinctCount.map(max => outputRows.fold(max)(max.min))

          if (maybeMinMax.isDefined || maybeNullCount.isDefined || cappedDistinctCount.isDefined) {
            Some(outputAttr -> ColumnStat(
              min = maybeMinMax.map(_._1),
              max = maybeMinMax.map(_._2),
              nullCount = maybeNullCount,
              distinctCount = cappedDistinctCount
            ))
          } else None
      }
  }

  /**
   * Distinct counts of the output columns for which every child has one. Two children with
   * numeric value ranges are combined under a uniform spread of each child's values over its
   * range: the values outside the common range add up, and inside it the two children share
   * values, so the larger count stands. Disjoint ranges therefore add up, and equal ranges give
   * the larger count. Without ranges (strings, or bounds not known) the children are assumed
   * to share one domain. The result is at most the union's row count.
   */
  private def computeDistinctCountStats(
      union: Union,
      outputRows: Option[BigInt]): Seq[(Attribute, ColumnStat)] = {
    val unionOutput = union.output
    union.children.map(_.output).transpose.zipWithIndex.flatMap { case (attrs, outputIndex) =>
      val stats = attrs.zipWithIndex.map { case (attr, childIndex) =>
        attr -> union.children(childIndex).stats.attributeStats.get(attr)
      }
      if (stats.forall(_._2.exists(_.distinctCount.isDefined))) {
        val combined = stats.map { case (attr, stat) =>
          (stat.get.distinctCount.get.toDouble, valueRange(attr.dataType, stat.get))
        }.reduceLeft(combineDistinctCounts)._1
        val sum = stats.map(_._2.get.distinctCount.get).sum
        val ndv = BigDecimal(math.ceil(combined)).toBigInt.min(sum)
        val capped = outputRows.map(ndv.min).getOrElse(ndv)
        Some(unionOutput(outputIndex) -> ColumnStat(distinctCount = Some(capped)))
      } else {
        None
      }
    }
  }

  private def valueRange(dt: DataType, stat: ColumnStat): Option[(Double, Double)] = {
    if (isTypeSupported(dt) && stat.hasMinMaxStats) {
      Try((toDouble(stat.min.get, dt), toDouble(stat.max.get, dt))).toOption
        .filter { case (lo, hi) => !lo.isNaN && !hi.isNaN && lo <= hi }
    } else {
      None
    }
  }

  private def combineDistinctCounts(
      a: (Double, Option[(Double, Double)]),
      b: (Double, Option[(Double, Double)])): (Double, Option[(Double, Double)]) = {
    (a, b) match {
      case ((ndvA, Some((loA, hiA))), (ndvB, Some((loB, hiB)))) =>
        val lo = math.max(loA, loB)
        val hi = math.min(hiA, hiB)
        val range = Some((math.min(loA, loB), math.max(hiA, hiB)))
        if (lo > hi) {
          (ndvA + ndvB, range)
        } else {
          // The share of each child's values that falls into the common range
          def shared(ndv: Double, from: Double, to: Double): Double =
            if (to > from) ndv * (hi - lo) / (to - from) else ndv
          val sharedA = shared(ndvA, loA, hiA)
          val sharedB = shared(ndvB, loB, hiB)
          ((ndvA - sharedA) + (ndvB - sharedB) + math.max(sharedA, sharedB), range)
        }
      case ((ndvA, _), (ndvB, _)) =>
        (math.max(ndvA, ndvB), None)
    }
  }
}
