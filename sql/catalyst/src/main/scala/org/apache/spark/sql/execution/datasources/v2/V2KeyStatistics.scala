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

import java.util.{List => JList, Map => JMap}
import java.util.concurrent.ConcurrentHashMap

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import com.google.common.cache.{Cache, CacheBuilder}

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeSet}
import org.apache.spark.sql.connector.read.{Scan, SupportsReportStatistics}

/**
 * Statistics about combinations of columns that a DSv2 source may report beyond the
 * `Statistics` interface. A source offers them as public methods on the object its
 * `estimateStatistics()` returns; they are called by reflection, so a source needs no Spark
 * interface for them and a Spark without this class ignores them:
 *
 *  - `java.util.Map<java.util.List<String>, Long> columnGroupDistinctCounts()`: the number of
 *    distinct value combinations of groups of top-level columns, by column names.
 *  - `byte[] keySketch(java.util.List<String> columnNames)`: a serialized compact theta sketch
 *    (Apache DataSketches) of the distinct values of a column, or of the distinct combinations
 *    of a column group in the given column order; null if the source has none. Sketches of two
 *    tables can be intersected when the columns have the same types.
 */
private[sql] object V2KeyStatistics extends Logging {

  private class Holder(val statistics: Option[AnyRef]) {
    val sketches = new ConcurrentHashMap[Seq[String], Option[Array[Byte]]]()
  }

  // Sketches are asked for again and again while joins are reordered. A scan reports the same
  // statistics every time, so they are kept per scan instance.
  private val perScan: Cache[Scan, Holder] =
    CacheBuilder.newBuilder().weakKeys().maximumSize(256).build[Scan, Holder]()

  private def invoke(target: AnyRef, name: String, args: (Class[_], AnyRef)*): Option[AnyRef] = {
    try {
      val method = target.getClass.getMethod(name, args.map(_._1): _*)
      // the reporting class itself need not be public
      method.setAccessible(true)
      Option(method.invoke(target, args.map(_._2): _*))
    } catch {
      case _: NoSuchMethodException => None
      case NonFatal(e) =>
        logDebug(s"Cannot read $name of ${target.getClass.getName}", e)
        None
    }
  }

  /** Distinct counts of the column groups whose columns are all in `output`. */
  def columnGroups(statistics: AnyRef, output: Seq[Attribute]): Seq[(AttributeSet, BigInt)] = {
    invoke(statistics, "columnGroupDistinctCounts") match {
      case Some(groups: JMap[_, _]) =>
        try {
          groups.asScala.toSeq.flatMap { case (names, count) =>
            val attrs = names.asInstanceOf[JList[_]].asScala.toSeq.map { name =>
              output.find(_.name.equalsIgnoreCase(name.toString))
            }
            if (attrs.size >= 2 && attrs.forall(_.isDefined)) {
              Some(AttributeSet(attrs.flatten) -> BigInt(count.asInstanceOf[Number].longValue))
            } else {
              None
            }
          }.filter(_._2 > 0)
        } catch {
          case NonFatal(e) =>
            logDebug("Cannot read column group distinct counts", e)
            Nil
        }
      case _ => Nil
    }
  }

  /** The scan's sketch of the distinct combinations of these columns, in this order. */
  def keySketch(scan: Scan, columns: Seq[String]): Option[Array[Byte]] = {
    val holder = perScan.get(scan, () => new Holder(scan match {
      case s: SupportsReportStatistics =>
        try Option(s.estimateStatistics()) catch { case NonFatal(_) => None }
      case _ => None
    }))
    holder.statistics.flatMap { statistics =>
      holder.sketches.computeIfAbsent(columns.map(_.toLowerCase(java.util.Locale.ROOT)), _ =>
        invoke(statistics, "keySketch", classOf[JList[_]] -> columns.asJava).collect {
          case bytes: Array[Byte] if bytes.nonEmpty => bytes
        })
    }
  }
}
