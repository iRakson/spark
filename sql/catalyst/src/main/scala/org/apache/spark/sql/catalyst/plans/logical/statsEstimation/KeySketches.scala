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

import scala.util.control.NonFatal

import org.apache.datasketches.memory.Memory
import org.apache.datasketches.theta.{SetOperation, Sketches}

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan

/**
 * A relation that has sketches of the distinct values of its keys: serialized compact theta
 * sketches (Apache DataSketches). Sketches of two relations can be intersected, which tells
 * how many key values the relations have in common.
 */
trait ProvidesKeySketches { self: LogicalPlan =>

  /**
   * The sketch of the distinct values of one output attribute, or of the distinct combinations
   * of several in the given order, measured on the whole relation. None if there is none.
   */
  def keySketch(attributes: Seq[Attribute]): Option[Array[Byte]]
}

object KeySketches extends Logging {

  /**
   * Distinct key values of two relations and how many of them the relations have in common.
   * `common` is an upper bound (two standard deviations) of at least one value: a sketch
   * cannot tell a small intersection from an empty one.
   */
  case class Overlap(left: Double, right: Double, common: Double)

  def overlap(left: Array[Byte], right: Array[Byte]): Option[Overlap] = {
    try {
      val l = Sketches.wrapSketch(Memory.wrap(left))
      val r = Sketches.wrapSketch(Memory.wrap(right))
      val common = SetOperation.builder().buildIntersection().intersect(l, r)
      val overlap = Overlap(l.getEstimate, r.getEstimate, math.max(1.0, common.getUpperBound(2)))
      if (overlap.left >= 1.0 && overlap.right >= 1.0) Some(overlap) else None
    } catch {
      case NonFatal(e) =>
        // sketches of different seeds, or not theta sketches at all
        logDebug("Cannot intersect key sketches", e)
        None
    }
  }
}
