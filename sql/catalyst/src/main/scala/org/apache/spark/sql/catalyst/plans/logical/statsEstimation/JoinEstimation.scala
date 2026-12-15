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

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeMap, AttributeReference, AttributeSet, Equality, Expression, ExpressionSet, Not}
import org.apache.spark.sql.catalyst.expressions.Literal.TrueLiteral
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical.{ColumnStat, Filter, Histogram, Join, LeafNode, LogicalPlan, Statistics}
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils._
import org.apache.spark.sql.internal.SQLConf

/** A relation with given statistics: the estimated output of a join, to estimate a filter on. */
private[statsEstimation] case class EstimatedRelation(
    output: Seq[Attribute],
    estimated: Statistics) extends LeafNode {
  override def computeStats(): Statistics = estimated
}

case class JoinEstimation(join: Join) extends Logging {

  private val leftStats = join.left.stats
  private val rightStats = join.right.stats

  /**
   * Estimate statistics after join. Return `None` if the join type is not supported, or we don't
   * have enough statistics for estimation.
   */
  def estimate: Option[Statistics] = {
    join.joinType match {
      case Inner | Cross =>
        estimateInnerOuterJoin().map(applyResidualCondition)
      case LeftOuter | RightOuter | FullOuter =>
        estimateInnerOuterJoin()
      case LeftSemi | LeftAnti =>
        estimateLeftSemiAntiJoin()
      case _ =>
        logDebug(s"[CBO] Unsupported join type: ${join.joinType}")
        None
    }
  }

  /**
   * Applies the part of an inner join's condition that the equi-join keys do not cover, as a
   * filter over the join's estimated output. Conditions filter estimation cannot handle keep
   * every row, as before.
   */
  private def applyResidualCondition(equiJoinStats: Statistics): Statistics = {
    if (!SQLConf.get.cboJoinResidualSelectivityEnabled ||
        !equiJoinStats.rowCount.exists(_ > 0)) {
      equiJoinStats
    } else {
      val residual = join match {
        case ExtractEquiJoinKeys(_, _, _, otherCondition, _, _, _, _) => otherCondition
        case _ => join.condition
      }
      residual.flatMap { condition =>
        // Filter estimation takes two columns with the same value range as always equal, so
        // "a <> b" on such columns (TPC-DS q95: two warehouses of one order) would keep no row.
        // Two different columns are rarely equal: let the inequality keep every row.
        val estimable = condition.transform {
          case Not(Equality(_: Attribute, _: Attribute)) => TrueLiteral
        }
        FilterEstimation(Filter(estimable, EstimatedRelation(join.output, equiJoinStats))).estimate
      }.getOrElse(equiJoinStats)
    }
  }

  /**
   * Estimate output size and number of rows after a join operator, and update output column stats.
   */
  private def estimateInnerOuterJoin(): Option[Statistics] = join match {
    case _ if !rowCountsExist(join.left, join.right) =>
      None

    case ExtractEquiJoinKeys(joinType, leftKeys, rightKeys, _, _, left, right, _) =>
      // 1. Compute join selectivity
      val joinKeyPairs = extractJoinKeysWithColStats(leftKeys, rightKeys)
      val leftSideUniqueness = left.distinctKeys.exists(_.subsetOf(ExpressionSet(leftKeys)))
      val rightSideUniqueness = right.distinctKeys.exists(_.subsetOf(ExpressionSet(rightKeys)))
      val (perKeyRows, keyStatsAfterJoin) =
        computeCardinalityAndStats(joinKeyPairs, leftSideUniqueness, rightSideUniqueness)
      val byKeysOrGroups = columnGroupCardinality(leftKeys, rightKeys)
        .map(_.min(perKeyRows)).getOrElse(perKeyRows)
      val numInnerJoinedRows = keyOverlapShare(leftKeys, rightKeys)
        .map(share => ceil(BigDecimal(byKeysOrGroups) * BigDecimal(share)).max(1))
        .getOrElse(byKeysOrGroups)

      // 2. Estimate the number of output rows
      val leftRows = leftStats.rowCount.get
      val rightRows = rightStats.rowCount.get

      // Make sure outputRows won't be too small based on join type.
      val outputRows = joinType match {
        case LeftOuter =>
          // All rows from left side should be in the result.
          leftRows.max(numInnerJoinedRows)
        case RightOuter =>
          // All rows from right side should be in the result.
          rightRows.max(numInnerJoinedRows)
        case FullOuter =>
          // T(A FOJ B) = T(A LOJ B) + T(A ROJ B) - T(A IJ B)
          leftRows.max(numInnerJoinedRows) + rightRows.max(numInnerJoinedRows) - numInnerJoinedRows
        case _ =>
          assert(joinType == Inner || joinType == Cross)
          // Don't change for inner or cross join
          numInnerJoinedRows
      }

      // 3. Update statistics based on the output of join
      val inputAttrStats = leftStats.attributeStats ++ rightStats.attributeStats
      val attributesWithStat = join.output.filter(a =>
        inputAttrStats.get(a).map(_.hasCountStats).getOrElse(false))
      val (fromLeft, fromRight) = attributesWithStat.partition(join.left.outputSet.contains(_))

      val outputStats: Seq[(Attribute, ColumnStat)] = if (outputRows == 0) {
        // The output is empty, we don't need to keep column stats.
        Nil
      } else if (numInnerJoinedRows == 0) {
        joinType match {
          // For outer joins, if the join selectivity is 0, the number of output rows is the
          // same as that of the outer side. And column stats of join keys from the outer side
          // keep unchanged, while column stats of join keys from the other side should be updated
          // based on added null values.
          case LeftOuter =>
            fromLeft.map(a => (a, inputAttrStats(a))) ++
              fromRight.map(a => (a, nullColumnStat(a.dataType, leftRows)))
          case RightOuter =>
            fromRight.map(a => (a, inputAttrStats(a))) ++
              fromLeft.map(a => (a, nullColumnStat(a.dataType, rightRows)))
          case FullOuter =>
            fromLeft.map { a =>
              val oriColStat = inputAttrStats(a)
              (a, oriColStat.copy(nullCount = Some(oriColStat.nullCount.get + rightRows)))
            } ++ fromRight.map { a =>
              val oriColStat = inputAttrStats(a)
              (a, oriColStat.copy(nullCount = Some(oriColStat.nullCount.get + leftRows)))
            }
          case _ =>
            assert(joinType == Inner || joinType == Cross)
            Nil
        }
      } else if (numInnerJoinedRows == leftRows * rightRows) {
        // Cartesian product, just propagate the original column stats
        inputAttrStats.toSeq
      } else {
        join.joinType match {
          // For outer joins, don't update column stats from the outer side.
          case LeftOuter =>
            fromLeft.map(a => (a, inputAttrStats(a))) ++
              updateOutputStats(outputRows, fromRight, inputAttrStats, keyStatsAfterJoin)
          case RightOuter =>
            updateOutputStats(outputRows, fromLeft, inputAttrStats, keyStatsAfterJoin) ++
              fromRight.map(a => (a, inputAttrStats(a)))
          case FullOuter =>
            inputAttrStats.toSeq
          case _ =>
            assert(joinType == Inner || joinType == Cross)
            // Update column stats from both sides for inner or cross join.
            updateOutputStats(outputRows, attributesWithStat, inputAttrStats, keyStatsAfterJoin)
        }
      }

      val outputAttrStats = AttributeMap(outputStats)
      Some(Statistics(
        sizeInBytes = getOutputSize(join.output, outputRows, outputAttrStats),
        rowCount = Some(outputRows),
        attributeStats = outputAttrStats))

    case _ =>
      // When there is no equi-join condition, we do estimation like cartesian product.
      val inputAttrStats = leftStats.attributeStats ++ rightStats.attributeStats
      // Propagate the original column stats
      val outputRows = leftStats.rowCount.get * rightStats.rowCount.get
      Some(Statistics(
        sizeInBytes = getOutputSize(join.output, outputRows, inputAttrStats),
        rowCount = Some(outputRows),
        attributeStats = inputAttrStats))
  }

  // scalastyle:off
  /**
   * The number of rows of A inner join B on A.k1 = B.k1 is estimated by this basic formula:
   * T(A IJ B) = T(A) * T(B) / max(V(A.k1), V(B.k1)),
   * where V is the number of distinct values (ndv) of that column. The underlying assumption for
   * this formula is: each value of the smaller domain is included in the larger domain.
   *
   * Generally, inner join with multiple join keys can be estimated based on the above formula:
   * T(A IJ B) = T(A) * T(B) / (max(V(A.k1), V(B.k1)) * max(V(A.k2), V(B.k2)) * ... * max(V(A.kn), V(B.kn)))
   * However, the denominator can become very large and excessively reduce the result, so we use a
   * conservative strategy to take only the largest max(V(A.ki), V(B.ki)) as the denominator.
   *
   * That is, join estimation is based on the most selective join keys. We follow this strategy
   * when different types of column statistics are available. E.g., if card1 is the cardinality
   * estimated by ndv of join key A.k1 and B.k1, card2 is the cardinality estimated by histograms
   * of join key A.k2 and B.k2, then the result cardinality would be min(card1, card2).
   *
   * @param keyPairs pairs of join keys
   *
   * @return join cardinality, and column stats for join keys after the join
   */
  // scalastyle:on
  private def computeCardinalityAndStats(
      keyPairs: Seq[(AttributeReference, AttributeReference)],
      leftSideUniqueness: Boolean,
      rightSideUniqueness: Boolean): (BigInt, AttributeMap[ColumnStat]) = {
    // If there's no column stats available for join keys, estimate as cartesian product.
    var joinCard: BigInt = (leftSideUniqueness, rightSideUniqueness) match {
      case (true, true) => leftStats.rowCount.get.min(rightStats.rowCount.get)
      case (true, false) => rightStats.rowCount.get
      case (false, true) => leftStats.rowCount.get
      case _ => leftStats.rowCount.get * rightStats.rowCount.get
    }
    val keyStatsAfterJoin = new mutable.HashMap[Attribute, ColumnStat]()
    var i = 0
    while (i < keyPairs.length && joinCard != 0) {
      val (leftKey, rightKey) = keyPairs(i)
      // Check if the two sides are disjoint
      val leftKeyStat = leftStats.attributeStats(leftKey)
      val rightKeyStat = rightStats.attributeStats(rightKey)
      val lInterval = ValueInterval(leftKeyStat.min, leftKeyStat.max, leftKey.dataType)
      val rInterval = ValueInterval(rightKeyStat.min, rightKeyStat.max, rightKey.dataType)
      if (ValueInterval.isIntersected(lInterval, rInterval)) {
        val (newMin, newMax) = ValueInterval.intersect(lInterval, rInterval, leftKey.dataType)
        val (card, joinStat) = (leftKeyStat.histogram, rightKeyStat.histogram) match {
          case (Some(l: Histogram), Some(r: Histogram)) =>
            computeByHistogram(leftKey, rightKey, l, r, newMin, newMax)
          case _ =>
            computeByNdv(leftKey, rightKey, newMin, newMax)
        }
        keyStatsAfterJoin +=
          // Histograms are propagated as unchanged. During future estimation, they should be
          // truncated by the updated max/min. In this way, only pointers of the histograms are
          // propagated and thus reduce memory consumption.
          (leftKey -> joinStat.copy(histogram = leftKeyStat.histogram)) +=
            (rightKey -> joinStat.copy(histogram = rightKeyStat.histogram))
        // Return cardinality estimated from the most selective join keys.
        if (card < joinCard) joinCard = card
      } else {
        // One of the join key pairs is disjoint, thus the two sides of join is disjoint.
        joinCard = 0
      }
      i += 1
    }
    (joinCard, AttributeMap(keyStatsAfterJoin))
  }

  /**
   * The share of an equi-join's estimated rows that remains when not every key value of one
   * table exists in the other. The estimate from distinct counts assumes that all key values
   * of the side with fewer of them exist on the other side. That holds for a foreign key, and
   * not for two unrelated tables. With V(L) and V(R) distinct key values in the two tables and
   * C of them in both, the share is C / min(V(L), V(R)).
   *
   * V(L), V(R) and C come from sketches of the whole tables: filters and joins below are taken
   * to keep the common and the other key values alike. The estimate itself stays with the
   * distinct counts of the join's inputs, so a foreign-key join (share 1) is not changed.
   *
   * Every key pair of the same type is tried by itself, and all pairs together as a tuple when
   * both tables have a sketch for that combination of columns. A row finds a partner only if
   * every one of these holds, so the lowest share is used.
   */
  private def keyOverlapShare(
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression]): Option[Double] = {
    if (!SQLConf.get.cboJoinKeyOverlapEnabled) return None
    val pairs = leftKeys.zip(rightKeys).collect {
      case (l: Attribute, r: Attribute) if l.dataType == r.dataType => (l, r)
    }
    def sketched(plan: LogicalPlan, keys: Seq[Attribute]): Option[Array[Byte]] = {
      plan.collectLeaves().collectFirst {
        case p: ProvidesKeySketches if keys.forall(p.outputSet.contains) => p
      }.flatMap(_.keySketch(keys))
    }
    def shareBy(keys: Seq[(Attribute, Attribute)]): Option[Double] = {
      for {
        l <- sketched(join.left, keys.map(_._1))
        r <- sketched(join.right, keys.map(_._2))
        overlap <- KeySketches.overlap(l, r)
      } yield math.min(1.0, overlap.common / math.min(overlap.left, overlap.right))
    }
    // A sketch of several columns is taken in one column order, which is not known here
    val asTuple = if (pairs.size >= 2 && pairs.size <= 4 && pairs.size == leftKeys.size) {
      pairs.permutations.flatMap(shareBy).take(1).toSeq
    } else {
      Nil
    }
    val shares = pairs.flatMap(pair => shareBy(Seq(pair))) ++ asTuple
    if (shares.isEmpty) None else Some(shares.min)
  }

  /**
   * (POC) Cardinality of a multi-column equi-join from the joint NDV of its key tuple:
   * T(A IJ B) = T(A) * T(B) / max(V(A.keys), V(B.keys)), the single-key containment formula
   * applied to the tuple. Spark's default takes the most selective single key, which treats a
   * composite key such as (item, ticket) as if its columns were fully correlated and can
   * overestimate a primary-key join by orders of magnitude.
   *
   * Applies only when at least one side's key tuple is covered by a column group with a known
   * joint NDV (see [[keyTupleNdv]]); the other side then uses its largest single-key NDV, a lower
   * bound of its tuple NDV, so the result errs high. Returns None when no group applies, and the
   * caller never lets this raise the estimate.
   */
  private def columnGroupCardinality(
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression]): Option[BigInt] = {
    if (leftKeys.size < 2 || !SQLConf.get.cboJoinColumnGroupNdvEnabled) return None
    val lAttrs = leftKeys.collect { case a: Attribute => a }
    val rAttrs = rightKeys.collect { case a: Attribute => a }
    if (lAttrs.size != leftKeys.size || rAttrs.size != rightKeys.size) return None
    val (lNdv, lKnown) = keyTupleNdv(join.left, lAttrs, leftStats)
    val (rNdv, rKnown) = keyTupleNdv(join.right, rAttrs, rightStats)
    val denominator = lNdv.max(rNdv)
    if ((!lKnown && !rKnown) || denominator <= 0) {
      None
    } else {
      val rows = BigDecimal(leftStats.rowCount.get * rightStats.rowCount.get) /
        BigDecimal(denominator)
      Some(ceil(rows))
    }
  }

  /**
   * NDV of the key tuple on one side of a join, and whether it came from a column group.
   *
   * Known: a base relation under `plan` has a column group whose attributes are all among the
   * keys. Its NDV is scaled up by the NDVs of any extra keys (independence for those only), then
   * capped at the side's estimated row count, since filters below the join can only remove
   * distinct tuples. With several matching groups the largest one wins.
   *
   * Unknown: the largest single-key NDV (or the row count if no key has one).
   */
  private def keyTupleNdv(
      plan: LogicalPlan,
      keys: Seq[Attribute],
      stats: Statistics): (BigInt, Boolean) = {
    val rows = stats.rowCount.get
    def keyNdv(a: Attribute): Option[BigInt] =
      stats.attributeStats.get(a).flatMap(_.distinctCount)
    val keySet = AttributeSet(keys)
    val groups = plan.collectLeaves().flatMap(_.stats.columnGroupNdv)
      .filter { case (g, _) => g.nonEmpty && g.subsetOf(keySet) }
    if (groups.isEmpty) {
      val perKey = keys.flatMap(keyNdv)
      (if (perKey.isEmpty) rows else perKey.max.min(rows), false)
    } else {
      val (group, ndv) = groups.maxBy(_._1.size)
      val extra = keys.filterNot(group.contains)
        .map(a => keyNdv(a).getOrElse(rows)).foldLeft(BigInt(1))(_ * _)
      ((ndv * extra).min(rows), true)
    }
  }

  /** Returns join cardinality and the column stat for this pair of join keys. */
  private def computeByNdv(
      leftKey: AttributeReference,
      rightKey: AttributeReference,
      min: Option[Any],
      max: Option[Any]): (BigInt, ColumnStat) = {
    val leftKeyStat = leftStats.attributeStats(leftKey)
    val rightKeyStat = rightStats.attributeStats(rightKey)
    val maxNdv = leftKeyStat.distinctCount.get.max(rightKeyStat.distinctCount.get)
    // Compute cardinality by the basic formula.
    val card = BigDecimal(leftStats.rowCount.get * rightStats.rowCount.get) / BigDecimal(maxNdv)

    // Get the intersected column stat.
    val newNdv = Some(leftKeyStat.distinctCount.get.min(rightKeyStat.distinctCount.get))
    val newMaxLen = if (leftKeyStat.maxLen.isDefined && rightKeyStat.maxLen.isDefined) {
      Some(math.min(leftKeyStat.maxLen.get, rightKeyStat.maxLen.get))
    } else {
      None
    }
    val newAvgLen = if (leftKeyStat.avgLen.isDefined && rightKeyStat.avgLen.isDefined) {
      Some((leftKeyStat.avgLen.get + rightKeyStat.avgLen.get) / 2)
    } else {
      None
    }
    val newStats = ColumnStat(newNdv, min, max, Some(0), newAvgLen, newMaxLen)

    (ceil(card), newStats)
  }

  /** Compute join cardinality using equi-height histograms. */
  private def computeByHistogram(
      leftKey: AttributeReference,
      rightKey: AttributeReference,
      leftHistogram: Histogram,
      rightHistogram: Histogram,
      newMin: Option[Any],
      newMax: Option[Any]): (BigInt, ColumnStat) = {
    val overlappedRanges = getOverlappedRanges(
      leftHistogram = leftHistogram,
      rightHistogram = rightHistogram,
      // Only numeric values have equi-height histograms.
      lowerBound = newMin.get.toString.toDouble,
      upperBound = newMax.get.toString.toDouble)

    var card: BigDecimal = 0
    var totalNdv: Double = 0
    for (i <- overlappedRanges.indices) {
      val range = overlappedRanges(i)
      if (i == 0 || range.hi != overlappedRanges(i - 1).hi) {
        // If range.hi == overlappedRanges(i - 1).hi, that means the current range has only one
        // value, and this value is already counted in the previous range. So there is no need to
        // count it in this range.
        totalNdv += math.min(range.leftNdv, range.rightNdv)
      }
      // Apply the formula in this overlapped range.
      card += range.leftNumRows * range.rightNumRows / math.max(range.leftNdv, range.rightNdv)
    }

    val leftKeyStat = leftStats.attributeStats(leftKey)
    val rightKeyStat = rightStats.attributeStats(rightKey)
    val newMaxLen = if (leftKeyStat.maxLen.isDefined && rightKeyStat.maxLen.isDefined) {
      Some(math.min(leftKeyStat.maxLen.get, rightKeyStat.maxLen.get))
    } else {
      None
    }
    val newAvgLen = if (leftKeyStat.avgLen.isDefined && rightKeyStat.avgLen.isDefined) {
      Some((leftKeyStat.avgLen.get + rightKeyStat.avgLen.get) / 2)
    } else {
      None
    }
    val newStats = ColumnStat(Some(ceil(totalNdv)), newMin, newMax, Some(0), newAvgLen, newMaxLen)
    (ceil(card), newStats)
  }

  /**
   * Propagate or update column stats for output attributes.
   */
  private def updateOutputStats(
      outputRows: BigInt,
      output: Seq[Attribute],
      oldAttrStats: AttributeMap[ColumnStat],
      keyStatsAfterJoin: AttributeMap[ColumnStat]): Seq[(Attribute, ColumnStat)] = {
    val outputAttrStats = new ArrayBuffer[(Attribute, ColumnStat)]()
    val leftRows = leftStats.rowCount.get
    val rightRows = rightStats.rowCount.get

    output.foreach { a =>
      // check if this attribute is a join key
      if (keyStatsAfterJoin.contains(a)) {
        outputAttrStats += a -> keyStatsAfterJoin(a)
      } else {
        val oldColStat = oldAttrStats(a)
        val oldNumRows = if (join.left.outputSet.contains(a)) {
          leftRows
        } else {
          rightRows
        }
        val newColStat = oldColStat.updateCountStats(oldNumRows, outputRows, independent = true)
        // TODO: support nullCount updates for specific outer joins
        outputAttrStats += a -> newColStat
      }
    }
    outputAttrStats.toSeq
  }

  private def extractJoinKeysWithColStats(
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression]): Seq[(AttributeReference, AttributeReference)] = {
    leftKeys.zip(rightKeys).collect {
      // Currently we don't deal with equal joins like key1 = key2 + 5.
      // Note: join keys from EqualNullSafe also fall into this case (Coalesce), consider to
      // support it in the future by using `nullCount` in column stats.
      case (lk: AttributeReference, rk: AttributeReference)
        if columnStatsWithCountsExist((leftStats, lk), (rightStats, rk)) => (lk, rk)
    }
  }

  private def estimateLeftSemiAntiJoin(): Option[Statistics] = {
    // TODO: It's error-prone to estimate cardinalities for LeftSemi and LeftAnti based on basic
    // column stats. Now we just propagate the statistics from left side. We should do more
    // accurate estimation when advanced stats (e.g. histograms) are available.
    if (rowCountsExist(join.left)) {
      estimateLeftSemiJoinByKeys().orElse {
        val leftStats = join.left.stats
        // Propagate the original column stats for cartesian product
        val outputRows = leftStats.rowCount.get
        Some(Statistics(
          sizeInBytes = getOutputSize(join.output, outputRows, leftStats.attributeStats),
          rowCount = Some(outputRows),
          attributeStats = leftStats.attributeStats))
      }
    } else {
      None
    }
  }

  /**
   * A left semi join keeps the left rows whose key the right side has. Per key pair the right
   * side can match at most ndv(right key) of the left side's ndv(left key) values, so with
   * evenly frequent values the join keeps at most ndv(right) / ndv(left) of the left rows. The
   * most selective key pair is used, as for inner joins. A join condition beyond the equi-keys
   * is not estimated.
   */
  private def estimateLeftSemiJoinByKeys(): Option[Statistics] = join match {
    case ExtractEquiJoinKeys(LeftSemi, leftKeys, rightKeys, _, _, _, _, _)
        if SQLConf.get.cboSemiJoinSelectivityEnabled && rowCountsExist(join.right) =>
      val leftRows = leftStats.rowCount.get
      val rightRows = rightStats.rowCount.get
      // (left key, its distinct count, distinct count of the right key), at most the row counts
      val keyNdvs = extractJoinKeysWithColStats(leftKeys, rightKeys).map { case (lk, rk) =>
        (lk, leftStats.attributeStats(lk).distinctCount.get.min(leftRows),
          rightStats.attributeStats(rk).distinctCount.get.min(rightRows))
      }.filter(_._2 > 0)
      if (keyNdvs.isEmpty) {
        None
      } else {
        val selectivity = keyNdvs.map { case (_, leftNdv, rightNdv) =>
          if (rightNdv >= leftNdv) BigDecimal(1) else BigDecimal(rightNdv) / BigDecimal(leftNdv)
        }.min
        val outputRows = ceil(BigDecimal(leftRows) * selectivity)
        val keyNdvAfterJoin = keyNdvs.map { case (lk, leftNdv, rightNdv) =>
          lk.exprId -> leftNdv.min(rightNdv).min(outputRows)
        }.toMap
        val attributeStats = if (outputRows == 0) {
          AttributeMap[ColumnStat](Nil)
        } else {
          AttributeMap(leftStats.attributeStats.toSeq.map { case (attr, stat) =>
            attr -> (keyNdvAfterJoin.get(attr.exprId) match {
              case Some(ndv) =>
                // a null key matches nothing
                stat.copy(distinctCount = Some(ndv), nullCount = Some(0))
              case None =>
                stat.copy(
                  distinctCount = updateNdv(leftRows, outputRows, stat.distinctCount,
                    stat.distinctCount, independent = true),
                  nullCount = updateStat(leftRows, outputRows, stat.nullCount, stat.nullCount))
            })
          })
        }
        Some(Statistics(
          sizeInBytes = getOutputSize(join.output, outputRows, attributeStats),
          rowCount = Some(outputRows),
          attributeStats = attributeStats))
      }
    case _ => None
  }
}
