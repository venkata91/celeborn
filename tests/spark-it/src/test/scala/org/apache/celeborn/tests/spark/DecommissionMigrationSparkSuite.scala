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

package org.apache.celeborn.tests.spark

import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}

import scala.collection.JavaConverters._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration.Duration

import org.apache.spark.{HashPartitioner, ShuffleDependency, SparkConf, SparkContextHelper}
import org.apache.spark.rdd.RDD
import org.apache.spark.shuffle.celeborn.SparkShuffleManager
import org.apache.spark.sql.SparkSession
import org.apache.spark.util.LongAccumulator
import org.scalatest.concurrent.Eventually._
import org.scalatest.time.SpanSugar._

import org.apache.celeborn.client.{LifecycleManager, ShuffleClient}
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.protocol.{PartitionLocation, ShuffleMode}
import org.apache.celeborn.common.protocol.PbWorkerStatus.State
import org.apache.celeborn.common.util.CelebornExitKind
import org.apache.celeborn.service.deploy.worker.Worker
import org.apache.celeborn.service.deploy.worker.decommission.TargetedDecommissionSignalChecker

class DecommissionMigrationSparkSuite extends SparkTestBase {
  import DecommissionMigrationSparkSuite._

  private val numRecords = 20000
  private val numMaps = 4
  private val numPartitions = 8

  override def beforeAll(): Unit = {
    val workerConf = Map(
      CelebornConf.WORKER_DECOMMISSION_MIGRATION_ENABLED.key -> "true",
      CelebornConf.WORKER_DECOMMISSION_SIGNAL_CHECKER.key ->
        classOf[TargetedDecommissionSignalChecker].getName,
      CelebornConf.WORKER_DECOMMISSION_SIGNAL_CHECK_INTERVAL.key -> "200ms",
      CelebornConf.WORKER_DECOMMISSION_CHECK_INTERVAL.key -> "500ms",
      CelebornConf.WORKER_DECOMMISSION_FORCE_EXIT_TIMEOUT.key -> "10min",
      // Small flushes and chunks, so a paused reader still has chunks left to fetch.
      CelebornConf.WORKER_FLUSHER_BUFFER_SIZE.key -> "4k",
      CelebornConf.SHUFFLE_CHUNK_SIZE.key -> "4k")
    // Each test retires one worker, and the last test still needs a second one to move data to.
    setupMiniClusterWithRandomPorts(workerConf = workerConf, workerNum = 5)
  }

  override def beforeEach(): Unit = {
    ShuffleClient.reset()
  }

  private def newSession(extraConf: Map[String, String] = Map.empty): SparkSession = {
    val sparkConf = new SparkConf().setAppName("celeborn-decommission-migration")
      .setMaster("local[2]")
    val builder = SparkSession.builder()
      .config(updateSparkConf(sparkConf, ShuffleMode.HASH))
      .config(s"spark.${CelebornConf.CLIENT_SHUFFLE_DECOMMISSION_MIGRATION_ENABLED.key}", "true")
      .config(s"spark.${CelebornConf.APPLICATION_HEARTBEAT_INTERVAL.key}", "1s")
    extraConf.foreach { case (k, v) => builder.config(s"spark.$k", v) }
    builder.getOrCreate()
  }

  private def records(spark: SparkSession, mapRuns: LongAccumulator): RDD[Int] =
    spark.sparkContext.parallelize(0 until numRecords, numMaps).map { i =>
      mapRuns.add(1)
      i
    }

  private def shuffle(rdd: RDD[Int]): RDD[(Int, String)] =
    rdd.map(i => (i, s"value-$i-" * 16)).partitionBy(new HashPartitioner(numPartitions))

  // (partition, records, total value length, sum of value hashes), one row per reduce partition.
  private def summarize(
      shuffled: RDD[(Int, String)],
      pauseAfterFirstRecord: Boolean = false): Seq[(Int, Long, Long, Long)] =
    shuffled.mapPartitionsWithIndex { (index, it) =>
      var count = 0L
      var length = 0L
      var hash = 0L
      it.foreach { case (_, v) =>
        count += 1
        length += v.length
        hash += v.hashCode
        if (pauseAfterFirstRecord && count == 1) pauseReader(index)
      }
      Iterator((index, count, length, hash))
    }.collect().toSeq.sortBy(_._1)

  private def runMapStage(shuffled: RDD[(Int, String)]): Unit =
    SparkContextHelper.runMapStage(
      shuffled.dependencies.head.asInstanceOf[ShuffleDependency[_, _, _]])

  // Picks the live worker holding the most committed locations. Slot bookkeeping can't be used
  // because the LifecycleManager clears it at stage end.
  private def busiestLiveWorker(): Worker = {
    // The mid-stage test calls this when its only shuffle, the baseline, may be unregistered.
    val shuffleIds = Some(liveShuffles()).filter(_.nonEmpty)
      .getOrElse(lifecycleManager.registeredShuffle.asScala.toSeq)
    eventually(timeout(30.seconds), interval(100.millis)) {
      assert(shuffleIds.forall(lifecycleManager.commitManager.isStageEnd))
    }
    val held = shuffleIds.flatMap(locations).groupBy(_.getWorker.toUniqueId)
      .map { case (id, locs) => id -> locs.size }
    def heldBy(worker: Worker): Int = held.getOrElse(worker.workerInfo.toUniqueId, 0)
    val worker = workerInfos.keys
      .filter(_.workerStatusManager.getWorkerState() == State.Normal)
      .maxBy(heldBy)
    assert(heldBy(worker) > 0)
    worker
  }

  private def awaitExitAndStop(victim: Worker, exited: CountDownLatch, start: Long): Unit = {
    // Without migration the worker waits for the app's shuffles to expire or forceExitTimeout.
    assert(exited.await(2, TimeUnit.MINUTES), "decommission should finish once data moved")
    assert(victim.workerStatusManager.getWorkerState() == State.Exit)
    logInfo(s"${victim.workerInfo.readableAddress()} decommissioned in " +
      s"${System.currentTimeMillis() - start}ms.")
    victim.stop(CelebornExitKind.EXIT_IMMEDIATELY)
    victim.rpcEnv.shutdown()
  }

  private def decommission(victim: Worker): Unit = {
    val start = System.currentTimeMillis()
    awaitExitAndStop(victim, TargetedDecommissionSignalChecker.decommission(victim), start)
  }

  private def locations(shuffleId: Int): Seq[PartitionLocation] = {
    val groups = lifecycleManager.commitManager.getCommitHandler(shuffleId)
      .getReducerFileGroups(shuffleId)
    Option(groups).toSeq.flatMap(_.values().asScala).flatMap(_.asScala)
      .flatMap(l => Seq(l) ++ Option(l.getPeer))
  }

  // Spark may unregister an earlier shuffle. The source releases those without moving them.
  private def liveShuffles(): Seq[Int] =
    lifecycleManager.registeredShuffle.asScala.toSeq
      .filterNot(lifecycleManager.getUnregisterShuffleTime().containsKey(_))

  private def assertMovedOff(victim: Worker): Unit = {
    val shuffleIds = liveShuffles()
    shuffleIds.foreach { id =>
      assert(locations(id).forall(_.getWorker.toUniqueId != victim.workerInfo.toUniqueId))
    }
    // Replication is off, so replica locations in the latest shuffle can only come from migration.
    assert(locations(shuffleIds.max).exists(_.getMode == PartitionLocation.Mode.REPLICA))
  }

  test("reduce stage reads migrated partitions after the map stage's worker decommissions") {
    val spark = newSession()
    try {
      val baseline = summarize(shuffle(records(spark, spark.sparkContext.longAccumulator)))
      val mapRuns = spark.sparkContext.longAccumulator
      val shuffled = shuffle(records(spark, mapRuns))
      runMapStage(shuffled)
      val victim = busiestLiveWorker()
      decommission(victim)

      assert(summarize(shuffled) == baseline)
      assert(mapRuns.value == numRecords, "the map stage should not run again")
      assertMovedOff(victim)
    } finally {
      spark.stop()
    }
  }

  test("decommission during the map stage moves writes and committed data") {
    val spark = newSession()
    try {
      val baseline = summarize(shuffle(records(spark, spark.sparkContext.longAccumulator)))
      midStageVictim = busiestLiveWorker()
      midStageExited = null
      val start = System.currentTimeMillis()
      val mapRuns = spark.sparkContext.longAccumulator
      // The first half of the map tasks write normally. The second half start the decommission
      // and write once the LifecycleManager sees it, so their pushes get HARD_SPLIT and revive.
      val half = numMaps / 2
      val shuffled = shuffle(records(spark, mapRuns).mapPartitionsWithIndex { (index, it) =>
        if (index >= half) decommissionMidStage()
        it
      })
      runMapStage(shuffled)
      awaitExitAndStop(midStageVictim, midStageExited, start)

      assert(summarize(shuffled) == baseline)
      assert(mapRuns.value == numRecords, "the map stage should not run again")
      assertMovedOff(midStageVictim)
    } finally {
      spark.stop()
    }
  }

  // The executor keeps the file groups it got before the move. Opening a file on the gone worker
  // fails, so the reader asks the LifecycleManager where the file went and opens the copy.
  test("reducer that cached locations before the move reads the moved copies") {
    val spark = newSession()
    try {
      val mapRuns = spark.sparkContext.longAccumulator
      val shuffled = shuffle(records(spark, mapRuns))
      val baseline = summarize(shuffled)
      assert(mapRuns.value == numRecords)
      val victim = busiestLiveWorker()
      decommission(victim)

      assert(summarize(shuffled) == baseline)
      assert(mapRuns.value == numRecords, "the map stage should not run again")
      assertMovedOff(victim)
    } finally {
      spark.stop()
    }
  }

  test("reducer that started reading from the worker finishes there before it exits") {
    // One chunk in flight, so a reader paused after its first record still has chunks to fetch.
    val spark = newSession(Map(CelebornConf.CLIENT_FETCH_MAX_REQS_IN_FLIGHT.key -> "1"))
    readGate = new CountDownLatch(1)
    try {
      val baseline = summarize(shuffle(records(spark, spark.sparkContext.longAccumulator)))
      val mapRuns = spark.sparkContext.longAccumulator
      val shuffled = shuffle(records(spark, mapRuns))
      runMapStage(shuffled)

      // local[2] runs two reduce tasks at a time. Both stop after their first record.
      pausedReaders.clear()
      readersPaused = new CountDownLatch(2)
      val result = Future(summarize(shuffled, pauseAfterFirstRecord = true))(
        ExecutionContext.global)
      assert(readersPaused.await(1, TimeUnit.MINUTES), "reduce tasks should start")
      val shuffleId = lifecycleManager.registeredShuffle.asScala.max
      val reading = lifecycleManager.commitManager.getCommitHandler(shuffleId)
        .getReducerFileGroups(shuffleId).get(pausedReaders.peek()).asScala.head
      assert(reading.getStorageInfo.getChunkOffsets.size > 3, "the file needs 3+ chunks")
      val victim = workerInfos.keys.find(_.workerInfo == reading.getWorker).get
      assert(victim.fetchHandler.chunkStreamManager.getStreamsCount > 0)

      val start = System.currentTimeMillis()
      val exited = TargetedDecommissionSignalChecker.decommission(victim)
      // Every location moves and the victim stops waiting for every shuffle, but the paused
      // reader's open stream keeps it serving.
      eventually(timeout(2.minutes), interval(200.millis)) {
        assertMovedOff(victim)
        val pending = victim.storageManager.shuffleKeySet()
        pending.removeAll(victim.partitionMigrator.releasedShuffleKeys)
        assert(pending.isEmpty)
      }
      assert(!exited.await(3, TimeUnit.SECONDS), "the victim should wait for the open stream")
      assert(victim.fetchHandler.chunkStreamManager.getStreamsCount > 0)

      // The reader finishes on the victim. Losing it mid-read would fail the fetch and rerun
      // the map stage.
      readGate.countDown()
      assert(Await.result(result, Duration(2, TimeUnit.MINUTES)) == baseline)
      awaitExitAndStop(victim, exited, start)
      assert(mapRuns.value == numRecords, "the map stage should not run again")
    } finally {
      readGate.countDown()
      spark.stop()
    }
  }
}

object DecommissionMigrationSparkSuite {
  // Map tasks run in this JVM under local mode, so they reach the worker through these.
  @volatile var midStageVictim: Worker = _
  @volatile var midStageExited: CountDownLatch = _
  @volatile var readGate: CountDownLatch = new CountDownLatch(0)
  @volatile var readersPaused: CountDownLatch = new CountDownLatch(0)
  val pausedReaders = new ConcurrentLinkedQueue[Int]()

  def pauseReader(partition: Int): Unit = {
    val gate = readGate
    if (gate.getCount > 0) {
      pausedReaders.add(partition)
      readersPaused.countDown()
      gate.await(5, TimeUnit.MINUTES)
    }
  }

  def lifecycleManager: LifecycleManager =
    SparkContextHelper.env.shuffleManager.asInstanceOf[SparkShuffleManager].getLifecycleManager

  def decommissionMidStage(): Unit = synchronized {
    if (midStageExited == null) {
      midStageExited = TargetedDecommissionSignalChecker.decommission(midStageVictim)
    }
    val deadline = System.currentTimeMillis() + TimeUnit.MINUTES.toMillis(1)
    while (!lifecycleManager.workerStatusTracker.shuttingWorkers.contains(
        midStageVictim.workerInfo)) {
      assert(System.currentTimeMillis() < deadline, "LifecycleManager never saw the decommission")
      Thread.sleep(100)
    }
  }
}
