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

package org.apache.spark.sql.execution.exchange

import java.util.UUID
import java.util.concurrent._

import scala.concurrent.Promise
import scala.concurrent.duration.{Duration, NANOSECONDS}
import scala.reflect.ClassTag
import scala.util.control.NonFatal

import com.google.common.collect.MapMaker

import org.apache.spark._
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.internal.LogKeys._
import org.apache.spark.rdd.RDD
import org.apache.spark.scheduler.ExecutorCacheTaskLocation
import org.apache.spark.serializer.Serializer
import org.apache.spark.shuffle.ShuffleHandle
import org.apache.spark.shuffle.sort.SortShuffleManager
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.optimizer.ExecutorSideBroadcast
import org.apache.spark.sql.catalyst.plans.logical.Statistics
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils
import org.apache.spark.sql.catalyst.plans.physical.{BroadcastMode, BroadcastPartitioning, HashPartitioning, Partitioning, SinglePartition}
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.{SparkPlan, SQLExecution, UnsafeRowSerializer}
import org.apache.spark.sql.execution.adaptive.{AQEShuffleReadExec, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.joins.{EmptyHashedRelation, HashedRelation, HashedRelationBroadcastMode, PartitionedHashedRelation}
import org.apache.spark.sql.execution.metric.{SQLMetrics, SQLShuffleWriteMetricsReporter}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.LongType
import org.apache.spark.storage.{BroadcastBlockId, StorageLevel}
import org.apache.spark.unsafe.map.BytesToBytesMap
import org.apache.spark.util.{KeyLock, SparkFatalException, ThreadUtils, Utils}

/**
 * What the driver needs to know about a broadcast hash relation to plan and generate code for a
 * join. With a driver-side broadcast it is read from the relation; with an executor-side broadcast
 * the driver never holds the relation and an executor reports it.
 */
case class BroadcastRelationInfo(
    relationClass: String,
    keyIsUnique: Boolean,
    isEmpty: Boolean,
    estimatedSize: Long)

object BroadcastRelationInfo {
  def of(relation: HashedRelation): BroadcastRelationInfo = BroadcastRelationInfo(
    relation.getClass.getName,
    relation.keyIsUnique,
    relation == EmptyHashedRelation,
    relation.estimatedSize)

  def of(broadcast: Broadcast[HashedRelation]): BroadcastRelationInfo = broadcast match {
    case s: ShuffleBackedBroadcast[_] => s.relationInfo
    case _ => of(broadcast.value)
  }
}

/**
 * An RDD with the partitions and data of `prev` that also depends on `shuffle`. Tasks that read
 * an executor-side broadcast read that shuffle. Declaring it makes the scheduler recompute lost
 * shuffle output before it runs (or reruns after a fetch failure) the stage of this RDD.
 */
private[sql] class ShuffleDependentRDD[T: ClassTag](
    var prev: RDD[T],
    var shuffle: ShuffleDependency[_, _, _]) extends RDD[T](prev.context, Nil) {

  // Read by the shuffle reader of the tasks, like for ShuffledRowRDD.
  prev.context.setLocalProperty(
    SortShuffleManager.FETCH_SHUFFLE_BLOCKS_IN_BATCH_ENABLED_KEY,
    SQLConf.get.fetchShuffleBlocksInBatch.toString)

  override def getDependencies: Seq[Dependency[_]] = Seq(new OneToOneDependency(prev), shuffle)

  override val partitioner: Option[Partitioner] = prev.partitioner

  override protected def getPartitions: Array[Partition] = prev.partitions

  override def compute(split: Partition, context: TaskContext): Iterator[T] =
    prev.iterator(split, context)

  override def clearDependencies(): Unit = {
    super.clearDependencies()
    prev = null
    shuffle = null
  }
}

/**
 * A broadcast whose value every executor builds itself from the output of a shuffle: it reads
 * all partitions of the shuffle and applies `mode`. The value is built once per executor, kept in
 * its block manager under `BroadcastBlockId(id, "relation")` (counted as storage memory) and
 * removed with the broadcast. The driver only holds the shuffle's map statuses.
 *
 * When the shuffle is partitioned by the key of a hash relation (`keyPartitioned`), the executor
 * builds one relation per partition, `buildThreads` of them at a time, and the value is a
 * [[PartitionedHashedRelation]]. Otherwise one thread builds one relation from all partitions.
 *
 * RDDs whose tasks read the value must be wrapped with [[withDependency]].
 *
 * @param dependency the shuffle holding the rows, None when there are no rows
 * @param numRows number of rows in the shuffle
 * @param rowBytes their size in bytes as unsafe rows
 */
private[sql] class ShuffleBackedBroadcast[T: ClassTag](
    id: Long,
    @transient val dependency: Option[ShuffleDependency[Int, InternalRow, InternalRow]],
    mode: BroadcastMode,
    numRows: Long,
    rowBytes: Long = 0L,
    keyPartitioned: Boolean = false,
    buildThreads: Int = 1) extends Broadcast[T](id) {

  private val shuffleHandle: Option[ShuffleHandle] = dependency.map(_.shuffleHandle)
  private val numPartitions: Int = dependency.map(_.partitioner.numPartitions).getOrElse(0)

  // Broadcast ids start again with every SparkContext, the cache of relations is per JVM.
  private val cacheKey: String = UUID.randomUUID().toString

  @transient @volatile private var info: BroadcastRelationInfo = _

  /** Driver side: what an executor reported about the relation. */
  def relationInfo: BroadcastRelationInfo = {
    assert(info != null, s"The relation of $this has not been inspected")
    info
  }

  private[exchange] def setRelationInfo(relationInfo: BroadcastRelationInfo): Unit = {
    info = relationInfo
  }

  private def blockId = BroadcastBlockId(id, "relation")

  override protected def getValue(): T = {
    val cached = ShuffleBackedBroadcast.cache.get(cacheKey)
    val value = if (cached != null) {
      cached.asInstanceOf[T]
    } else {
      ShuffleBackedBroadcast.locks.withLock(cacheKey) {
        val again = ShuffleBackedBroadcast.cache.get(cacheKey)
        if (again != null) again.asInstanceOf[T] else readOrBuild()
      }
    }
    // Tasks work on read-only copies. When the block manager could not keep the relation, or
    // dropped it for another one, nothing else refers to it: the task holds on to it, so that
    // the tasks of a stage do not each build it again after a garbage collection.
    Option(TaskContext.get()).foreach(_.addTaskCompletionListener[Unit](_ => value.hashCode()))
    value
  }

  private def readOrBuild(): T = {
    val blockManager = SparkEnv.get.blockManager
    val stored = blockManager.getLocalValues(blockId).flatMap { result =>
      val value = if (result.data.hasNext) Some(result.data.next().asInstanceOf[T]) else None
      Option(TaskContext.get()) match {
        case Some(context) =>
          context.addTaskCompletionListener[Unit](_ => blockManager.releaseLock(blockId))
        case None => blockManager.releaseLock(blockId)
      }
      value
    }
    val value = stored.getOrElse {
      val built = build()
      // Counted as storage memory. When it does not fit, the relation is kept only for as long
      // as tasks use it and built again afterwards.
      if (!blockManager.putSingle(blockId, built, StorageLevel.MEMORY_ONLY, tellMaster = false)) {
        logWarning(log"Not enough storage memory to keep the relation of " +
          log"broadcast ${MDC(BROADCAST_ID, id)} on this executor")
      }
      built
    }
    ShuffleBackedBroadcast.cache.put(cacheKey, value.asInstanceOf[AnyRef])
    value
  }

  /** The rows of the partitions [`from`, `until`) of the shuffle, read for the task `context`. */
  private def rows(
      handle: ShuffleHandle,
      from: Int,
      until: Int,
      context: TaskContext): Iterator[InternalRow] = {
    val metrics = context.taskMetrics().createTempShuffleReadMetrics()
    SparkEnv.get.shuffleManager
      .getReader[Int, InternalRow](handle, from, until, context, metrics)
      .read().map(_._2)
  }

  private def build(): T = {
    val startNs = System.nanoTime()
    val value = (shuffleHandle, mode) match {
      case (None, _) => mode.transform(Iterator.empty, Some(numRows))
      case (Some(handle), hashed: HashedRelationBroadcastMode)
          if keyPartitioned && numPartitions > 1 =>
        val context = taskContext()
        val parts = ShuffleBackedBroadcast.inParallel(numPartitions, buildThreads, context) { p =>
          hashed.transformPartition(
            rows(handle, p, p + 1, context), numPartitions, numRows, rowBytes)
        }
        new PartitionedHashedRelation(parts.toArray, hashed.key.map(_.dataType).toArray)
      case (Some(handle), _) =>
        mode.transform(rows(handle, 0, numPartitions, taskContext()), Some(numRows))
    }
    logInfo(log"Built the relation of broadcast ${MDC(BROADCAST_ID, id)} from " +
      log"${MDC(NUM_ROWS, numRows)} rows in " +
      log"${MDC(TIME, Utils.getUsedTimeNs(startNs))}")
    value.asInstanceOf[T]
  }

  private def taskContext(): TaskContext = {
    val context = TaskContext.get()
    if (context == null) {
      throw SparkException.internalError(
        s"The executor-side broadcast $id can only be read by a task.", category = "BROADCAST")
    }
    context
  }

  /**
   * Makes every executor build the value, all at the same time, and returns the result of `f`
   * on the value of one of them. The tasks that read the value afterwards find it built, instead
   * of the first task of every executor building it while the other tasks of the executor wait.
   * An executor that gets no task here, or joins later, builds the value when it first reads it.
   */
  def buildOnExecutors[U: ClassTag](sc: SparkContext)(f: T => U): U = {
    val self = this
    val env = SparkEnv.get
    val executors = env.blockManager.master.getPeers(env.blockManager.blockManagerId)
    // one task per executor, or one task in local mode
    val tasks = if (executors.isEmpty) {
      Seq((0, Seq.empty[String]))
    } else {
      executors.zipWithIndex.map { case (executor, i) =>
        (i, Seq(ExecutorCacheTaskLocation(executor.host, executor.executorId).toString))
      }
    }
    ShuffleBackedBroadcast.withDependency(sc.makeRDD(tasks), this)
      .mapPartitions(_ => Iterator.single(f(self.value)))
      .collect().head
  }

  /** Runs `f` on the value in a task on one executor and returns its result. */
  def runOnExecutor[U: ClassTag](sc: SparkContext)(f: T => U): U = {
    val self = this
    ShuffleBackedBroadcast.withDependency(sc.parallelize(Seq(0), 1), this)
      .mapPartitions(_ => Iterator.single(f(self.value)))
      .collect().head
  }

  /** For tests: forgets the relation on this executor, so that the next read builds it again. */
  private[sql] def evictLocal(): Unit = {
    SparkEnv.get.blockManager.removeBlock(blockId, tellMaster = false)
    ShuffleBackedBroadcast.cache.remove(cacheKey)
  }

  /** For tests: whether this executor keeps the relation in its block manager. */
  private[sql] def isStoredLocally: Boolean =
    SparkEnv.get.blockManager.getStatus(blockId).isDefined

  override protected def doUnpersist(blocking: Boolean): Unit = {
    SparkEnv.get.blockManager.master.removeBroadcast(id, removeFromMaster = false, blocking)
  }

  override protected def doDestroy(blocking: Boolean): Unit = {
    SparkEnv.get.blockManager.master.removeBroadcast(id, removeFromMaster = true, blocking)
  }
}

private[sql] object ShuffleBackedBroadcast {
  // The relations in use on this executor. The block manager holds the strong reference.
  private val cache = new MapMaker().weakValues().makeMap[String, AnyRef]()
  private val locks = new KeyLock[String]

  // Threads that build the partitions of relations. They only run work handed to them by
  // inParallel, which never waits for other work of this pool from inside it.
  private lazy val buildPool = ThreadUtils.newDaemonCachedThreadPool(
    "executor-broadcast-build", math.max(Runtime.getRuntime.availableProcessors(), 1))

  /**
   * `f(0)` to `f(n - 1)`, computed by `threads` threads at a time on behalf of the task
   * `context`, which waits for them.
   */
  private def inParallel[U](n: Int, threads: Int, context: TaskContext)(f: Int => U): Seq[U] = {
    val next = new java.util.concurrent.atomic.AtomicInteger(0)
    val results = new java.util.concurrent.atomic.AtomicReferenceArray[AnyRef](n)
    val workers = (0 until math.max(1, math.min(threads, n))).map { _ =>
      buildPool.submit(new Callable[Unit] {
        override def call(): Unit = {
          // shuffle readers register listeners and metrics with the task
          TaskContext.setTaskContext(context)
          try {
            var i = next.getAndIncrement()
            while (i < n && !context.isInterrupted()) {
              results.set(i, f(i).asInstanceOf[AnyRef])
              i = next.getAndIncrement()
            }
          } finally {
            TaskContext.unset()
          }
        }
      })
    }
    try {
      workers.foreach(_.get())
    } catch {
      case e: ExecutionException =>
        workers.foreach(_.cancel(true))
        throw e.getCause
      case e: Throwable =>
        workers.foreach(_.cancel(true))
        throw e
    }
    context.killTaskIfInterrupted()
    (0 until n).map(results.get(_).asInstanceOf[U])
  }

  /** `rdd`, depending on the shuffle of `broadcast` when it is an executor-side broadcast. */
  def withDependency[T: ClassTag](rdd: RDD[T], broadcast: Broadcast[_]): RDD[T] = broadcast match {
    case s: ShuffleBackedBroadcast[_] if s.dependency.isDefined =>
      new ShuffleDependentRDD(rdd, s.dependency.get)
    case _ => rdd
  }
}

/**
 * A broadcast exchange for hash joins that does not move the rows through the driver. The rows
 * of `child` are written as a shuffle, and every executor that runs the join reads the whole
 * shuffle and builds the hash relation itself (see [[ShuffleBackedBroadcast]]). When `child` is a
 * completed shuffle stage of adaptive execution, that shuffle is read as it is and no job is run
 * to move the rows.
 *
 * One executor builds the relation first and reports its class, size and whether its keys are
 * unique, which the join needs to generate code.
 */
case class ExecutorBroadcastExchangeExec(
    mode: BroadcastMode,
    child: SparkPlan) extends BroadcastExchangeLike {

  private lazy val writeMetrics =
    SQLShuffleWriteMetricsReporter.createShuffleWriteMetrics(sparkContext)

  override lazy val metrics = Map(
    "dataSize" -> SQLMetrics.createSizeMetric(sparkContext, "data size"),
    "rowDataSize" -> SQLMetrics.createSizeMetric(sparkContext, "row data size"),
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
    "shuffleTime" -> SQLMetrics.createTimingMetric(sparkContext, "time to write the shuffle"),
    "buildTime" -> SQLMetrics.createTimingMetric(sparkContext, "time to build on the executors")
  ) ++ writeMetrics

  override def nodeName: String = "ExecutorBroadcastExchange"

  override def outputPartitioning: Partitioning = BroadcastPartitioning(mode)

  override def doCanonicalize(): SparkPlan = {
    ExecutorBroadcastExchangeExec(mode.canonicalized, child.canonicalized)
  }

  override def runtimeStatistics: Statistics = {
    Statistics(metrics("dataSize").value, Some(metrics("numOutputRows").value))
  }

  override def resetMetrics(): Unit = {
    // Like BroadcastExchangeExec: it is not materialized again, keep the metrics.
  }

  @transient
  private lazy val promise = Promise[Broadcast[Any]]()

  @transient
  override lazy val completionFuture: scala.concurrent.Future[Broadcast[Any]] = promise.future

  @transient
  private val timeout: Long = conf.broadcastTimeout

  // Same limits as BroadcastExchangeExec.
  @transient
  private lazy val maxBroadcastRows = mode match {
    case HashedRelationBroadcastMode(key, _)
      if !(key.length == 1 && key.head.dataType == LongType) =>
      (BytesToBytesMap.MAX_CAPACITY / 1.5).toLong
    case _ => 512000000
  }

  /** The completed shuffle stage that already holds exactly the rows of `child`, if any. */
  private def existingShuffle: Option[ShuffleExchangeExec] = {
    val stage = child match {
      case s: ShuffleQueryStageExec => Some(s)
      case r @ AQEShuffleReadExec(s: ShuffleQueryStageExec, _) if !r.hasSkewedPartition => Some(s)
      case _ => None
    }
    stage.filter(_ => conf.getConf(SQLConf.EXECUTOR_SIDE_BROADCAST_REUSE_SHUFFLE))
      .map(_.shuffle).collect { case s: ShuffleExchangeExec => s }
  }

  /**
   * Makes the rows of `child` available as a shuffle. Returns the shuffle (None when there are
   * no map tasks), the number of rows and their size in bytes as unsafe rows.
   */
  private def materializeRows()
      : (Option[ShuffleDependency[Int, InternalRow, InternalRow]], Long, Long) = {
    existingShuffle match {
      case Some(shuffle) =>
        val stats = ThreadUtils.awaitResult(shuffle.submitShuffleJob(), Duration.Inf)
        val rows = shuffle.runtimeStatistics.rowCount.map(_.toLong).getOrElse(0L)
        (Option(stats).map(_ => shuffle.shuffleDependency), rows, shuffle.metrics("dataSize").value)
      case None =>
        val rdd = child.execute()
        if (rdd.getNumPartitions == 0) {
          (None, 0L, 0L)
        } else {
          val serializer: Serializer =
            new UnsafeRowSerializer(child.output.size, longMetric("rowDataSize"))
          val dependency = ShuffleExchangeExec.prepareShuffleDependency(
            rdd, child.output, buildPartitioning, serializer, writeMetrics)
          ThreadUtils.awaitResult(sparkContext.submitMapStage(dependency), Duration.Inf)
          (Some(dependency),
            metrics(SQLShuffleWriteMetricsReporter.SHUFFLE_RECORDS_WRITTEN).value,
            metrics("rowDataSize").value)
        }
    }
  }

  /**
   * How the rows are written when this exchange writes them: by the partition of their key in a
   * [[PartitionedHashedRelation]], so that an executor builds the partitions in parallel.
   */
  private lazy val buildPartitioning: Partitioning = {
    val numPartitions = conf.getConf(SQLConf.EXECUTOR_SIDE_BROADCAST_BUILD_PARTITIONS)
    mode match {
      case HashedRelationBroadcastMode(key, false) if numPartitions > 1 =>
        // its partition ids are those of PartitionedHashedRelation.partitionId
        HashPartitioning(key, numPartitions)
      case _ => SinglePartition
    }
  }

  /** How many threads of an executor build the partitions at a time: its cores by default. */
  private def buildThreads: Int = {
    conf.getConf(SQLConf.EXECUTOR_SIDE_BROADCAST_BUILD_THREADS).getOrElse {
      val sc = sparkContext
      sc.conf.getOption("spark.executor.cores").map(_.toInt).getOrElse {
        val executors = SparkEnv.get.blockManager.master
          .getPeers(SparkEnv.get.blockManager.blockManagerId).size
        math.max(1, sc.defaultParallelism / math.max(1, executors))
      }
    }
  }

  @transient
  override lazy val relationFuture: Future[Broadcast[Any]] = {
    SQLExecution.withThreadLocalCaptured[Broadcast[Any]](
      session, BroadcastExchangeExec.executionContext) {
      try {
        // Setup a job tag here so later it may get cancelled by tag if necessary.
        sparkContext.addJobTag(jobTag)
        sparkContext.setInterruptOnCancel(true)
        val beforeShuffle = System.nanoTime()
        val (dependency, numRows, rowBytes) = materializeRows()
        val beforeBuild = System.nanoTime()
        longMetric("shuffleTime") += NANOSECONDS.toMillis(beforeBuild - beforeShuffle)
        longMetric("numOutputRows").set(numRows)
        if (numRows >= maxBroadcastRows) {
          throw QueryExecutionErrors.cannotBroadcastTableOverMaxTableRowsError(
            maxBroadcastRows, numRows)
        }
        // Checked on the expected size of the relation before any executor builds it, so that
        // no executor runs out of memory doing so, and again on its real size.
        val maxBytes = ExecutorSideBroadcast.maxRelationSize(conf)
        val expectedBytes = ExecutorSideBroadcast.relationSize(numRows, rowBytes)
        if (expectedBytes >= maxBytes) {
          throw QueryExecutionErrors.cannotBroadcastTableOverMaxTableBytesError(
            maxBytes, expectedBytes)
        }

        val keyPartitioned = existingShuffle.isEmpty && buildPartitioning != SinglePartition
        val broadcasted = new ShuffleBackedBroadcast[Any](
          SparkEnv.get.broadcastManager.newBroadcastId(), dependency, mode, numRows, rowBytes,
          keyPartitioned, buildThreads)
        sparkContext.cleaner.foreach(_.registerBroadcastForCleanup(broadcasted))
        val info = broadcasted.buildOnExecutors(sparkContext) { relation =>
          BroadcastRelationInfo.of(relation.asInstanceOf[HashedRelation])
        }
        broadcasted.setRelationInfo(info)
        longMetric("dataSize") += info.estimatedSize
        longMetric("buildTime") += NANOSECONDS.toMillis(System.nanoTime() - beforeBuild)
        if (info.estimatedSize >= maxBytes) {
          throw QueryExecutionErrors.cannotBroadcastTableOverMaxTableBytesError(
            maxBytes, info.estimatedSize)
        }

        val executionId = sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY)
        SQLMetrics.postDriverMetricUpdates(sparkContext, executionId, metrics.values.toSeq)
        promise.trySuccess(broadcasted)
        broadcasted
      } catch {
        // See BroadcastExchangeExec for why fatal errors are wrapped.
        case e if !NonFatal(e) =>
          val ex = new SparkFatalException(e)
          promise.tryFailure(ex)
          throw ex
        case e: Throwable =>
          promise.tryFailure(e)
          throw e
      }
    }
  }

  override protected def doPrepare(): Unit = {
    // Materialize the future.
    relationFuture
  }

  override protected def doExecute(): RDD[InternalRow] = {
    throw QueryExecutionErrors.executeCodePathUnsupportedError("ExecutorBroadcastExchange")
  }

  override protected[sql] def doExecuteBroadcast[T](): Broadcast[T] = {
    try {
      relationFuture.get(timeout, TimeUnit.SECONDS).asInstanceOf[Broadcast[T]]
    } catch {
      case ex: TimeoutException =>
        logError(log"Could not execute broadcast in ${MDC(TIMEOUT, timeout)} secs.", ex)
        if (!relationFuture.isDone) {
          sparkContext.cancelJobsWithTag(jobTag, "The corresponding broadcast query has failed.")
          relationFuture.cancel(true)
        }
        throw QueryExecutionErrors.executeBroadcastTimeoutError(timeout, Some(ex))
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): ExecutorBroadcastExchangeExec =
    copy(child = newChild)
}

object ExecutorBroadcastExchangeExec {

  /** Whether the broadcast of `child` for `mode` should be built by the executors. */
  def preferred(mode: BroadcastMode, child: SparkPlan, conf: SQLConf): Boolean = mode match {
    // A null-aware anti join inspects the relation on the driver.
    case HashedRelationBroadcastMode(_, false)
        if conf.getConf(SQLConf.EXECUTOR_SIDE_BROADCAST_ENABLED) =>
      // A build side too large for the executors keeps the driver-side broadcast and its
      // limits, as before: this is a hinted broadcast, join selection would not have chosen it.
      !child.logicalLink.exists(_.isStreaming) && estimatedSize(child).exists { size =>
        size > ExecutorSideBroadcast.minSize(conf) &&
          size <= ExecutorSideBroadcast.maxRelationSize(conf)
      }
    case _ => false
  }

  /**
   * The estimated size of the rows of `child`: measured when it is a completed shuffle stage
   * (which keeps the logical plan, and so the estimate, it was first planned from).
   */
  private def estimatedSize(child: SparkPlan): Option[BigInt] = {
    val stage = child match {
      case s: ShuffleQueryStageExec => Some(s)
      case AQEShuffleReadExec(s: ShuffleQueryStageExec, _) => Some(s)
      case _ => None
    }
    stage.filter(_.isMaterialized).map { s =>
      val stats = s.getRuntimeStatistics
      stats.rowCount.map(_ * EstimationUtils.getSizePerRow(s.output))
        .getOrElse(stats.sizeInBytes).max(stats.sizeInBytes)
    }.orElse(child.logicalLink.map(ExecutorSideBroadcast.estimatedSize))
  }

  /** The broadcast exchange to plan for `child`: driver-side or executor-side. */
  def create(mode: BroadcastMode, child: SparkPlan, conf: SQLConf): BroadcastExchangeLike = {
    if (preferred(mode, child, conf)) {
      ExecutorBroadcastExchangeExec(mode, child)
    } else {
      BroadcastExchangeExec(mode, child)
    }
  }
}
