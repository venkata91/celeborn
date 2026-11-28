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

package org.apache.celeborn.service.deploy.worker.decommission

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets
import java.util.{Collections, IdentityHashMap}
import java.util.concurrent.{CountDownLatch, TimeUnit}

import scala.collection.JavaConverters._

import org.apache.commons.io.IOUtils
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually.eventually
import org.scalatest.concurrent.Futures.{interval, timeout}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.time.SpanSugar._

import org.apache.celeborn.client.{LifecycleManager, ShuffleClientImpl}
import org.apache.celeborn.client.read.MetricsCallback
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.protocol.PartitionLocation
import org.apache.celeborn.common.protocol.PbWorkerStatus.State
import org.apache.celeborn.common.util.{CelebornExitKind, ThreadUtils}
import org.apache.celeborn.service.deploy.MiniClusterFeature
import org.apache.celeborn.service.deploy.worker.Worker

/** Fires only for workers whose conf the test added, so one worker in the cluster decommissions. */
class TargetedDecommissionSignalChecker(conf: CelebornConf) extends DecommissionSignalChecker {
  override def shouldDecommission(): Boolean =
    TargetedDecommissionSignalChecker.targets.contains(conf)
}

object TargetedDecommissionSignalChecker {
  val targets: java.util.Set[CelebornConf] =
    Collections.synchronizedSet(Collections.newSetFromMap(new IdentityHashMap[
      CelebornConf,
      java.lang.Boolean]()))

  /** Decommissions `worker` on its next check. The latch opens once it reaches Exit. */
  def decommission(worker: Worker): CountDownLatch = {
    val exited = new CountDownLatch(1)
    // The default exit action sleeps then calls System.exit, which would end the test JVM.
    worker.workerStatusManager.systemExitAction = () =>
      ThreadUtils.newThread(
        new Runnable {
          override def run(): Unit = {
            worker.decommissionWorker()
            exited.countDown()
          }
        },
        "test-decommission").start()
    targets.add(worker.conf)
    exited
  }
}

class DecommissionMigrationSuite extends AnyFunSuite with MiniClusterFeature
  with BeforeAndAfterAll {

  private val numMappers = 2
  private val numPartitions = 20
  private var masterPort = 0

  override def beforeAll(): Unit = {
    val workerConf = Map(
      CelebornConf.WORKER_DECOMMISSION_MIGRATION_ENABLED.key -> "true",
      CelebornConf.WORKER_DECOMMISSION_SIGNAL_CHECKER.key ->
        classOf[TargetedDecommissionSignalChecker].getName,
      CelebornConf.WORKER_DECOMMISSION_SIGNAL_CHECK_INTERVAL.key -> "200ms",
      CelebornConf.WORKER_DECOMMISSION_CHECK_INTERVAL.key -> "500ms",
      CelebornConf.WORKER_DECOMMISSION_FORCE_EXIT_TIMEOUT.key -> "10min",
      // Small flushes and chunks give each file several chunks, so the layout check means
      // something.
      CelebornConf.WORKER_FLUSHER_BUFFER_SIZE.key -> "4k",
      CelebornConf.SHUFFLE_CHUNK_SIZE.key -> "4k",
      // Every copy takes at least this long, longer than the slow test's askTimeout.
      CelebornConf.TEST_WORKER_DECOMMISSION_MIGRATION_IMPORT_CHUNK_DELAY.key -> "500ms")
    // Each test retires one worker, and the replicated case still needs three after that.
    val (master, _) = setupMiniClusterWithRandomPorts(workerConf = workerConf, workerNum = 6)
    masterPort = master.conf.masterPort
  }

  override def afterAll(): Unit = {
    shutdownMiniCluster()
  }

  private def payload(mapId: Int, partitionId: Int): String =
    s"map-$mapId-partition-$partitionId-" * (256 + partitionId * 64)

  private def locationsWithPeers(
      groups: java.util.Map[Integer, java.util.Set[PartitionLocation]]): Seq[PartitionLocation] =
    groups.values().asScala.flatMap(_.asScala).flatMap(l => Seq(l) ++ Option(l.getPeer)).toSeq

  /**
   * Runs a two-mapper shuffle and decommissions the worker holding the most slots, either after
   * the stage ends or between the two mappers, then reads every partition back.
   */
  private def runDecommission(
      app: String,
      replicate: Boolean,
      midStage: Boolean,
      extraClientConf: Map[String, String] = Map.empty): Unit = {
    val clientConf = new CelebornConf()
      .set(CelebornConf.MASTER_ENDPOINTS.key, s"localhost:$masterPort")
      .set(CelebornConf.CLIENT_PUSH_REPLICATE_ENABLED.key, replicate.toString)
      .set(CelebornConf.CLIENT_PUSH_BUFFER_MAX_SIZE.key, "256K")
      .set(CelebornConf.APPLICATION_HEARTBEAT_INTERVAL.key, "1s")
      .set(CelebornConf.CLIENT_SHUFFLE_DECOMMISSION_MIGRATION_ENABLED.key, "true")
      .set(CelebornConf.CLIENT_SHUFFLE_DECOMMISSION_MIGRATION_RETRY_BACKOFF.key, "1s")
      // The payloads repeat, so compressed batches stay under one 4k chunk.
      .set(CelebornConf.SHUFFLE_COMPRESSION_CODEC.key, "none")
    extraClientConf.foreach { case (k, v) => clientConf.set(k, v) }
    val lifecycleManager = new LifecycleManager(app, clientConf)
    val shuffleClient = new ShuffleClientImpl(app, clientConf, UserIdentifier("mock", "mock"))
    shuffleClient.setupLifecycleManagerRef(lifecycleManager.self)
    val metricsCallback = new MetricsCallback {
      override def incBytesRead(bytesRead: Long): Unit = {}
      override def incReadTime(time: Long): Unit = {}
    }
    def push(mapId: Int): Unit = (0 until numPartitions).foreach { partitionId =>
      val bytes = payload(mapId, partitionId).getBytes(StandardCharsets.UTF_8)
      shuffleClient.pushData(
        1,
        mapId,
        0,
        partitionId,
        bytes,
        0,
        bytes.length,
        numMappers,
        numPartitions)
    }

    try {
      push(0)
      val allocated = lifecycleManager.workerSnapshots(1)
      def slotsOn(worker: Worker): Int = Option(allocated.get(worker.workerInfo.toUniqueId))
        .map(i => i.getPrimaryPartitions().size + i.getReplicaPartitions().size).getOrElse(0)
      val victim = workerInfos.keys
        .filter(_.workerStatusManager.getWorkerState() == State.Normal)
        .maxBy(slotsOn)
      val victimId = victim.workerInfo.toUniqueId
      assert(slotsOn(victim) > 0)

      var exited: CountDownLatch = null
      var start = 0L
      def startDecommission(): Unit = {
        start = System.currentTimeMillis()
        exited = TargetedDecommissionSignalChecker.decommission(victim)
      }

      if (midStage) {
        startDecommission()
        // Mapper 1 then gets HARD_SPLIT from the victim and revives onto other workers.
        eventually(timeout(30.seconds), interval(200.millis)) {
          assert(lifecycleManager.workerStatusTracker.shuttingWorkers.contains(victim.workerInfo))
        }
      }
      push(1)
      (0 until numMappers).foreach(mapId =>
        shuffleClient.mapperEnd(1, mapId, 0, numMappers, numPartitions))
      eventually(timeout(30.seconds), interval(200.millis)) {
        assert(lifecycleManager.commitManager.isStageEnd(1))
      }
      val groups = lifecycleManager.commitManager.getCommitHandler(1).getReducerFileGroups(1)
      val victimIds =
        if (midStage) {
          Set.empty[String]
        } else {
          locationsWithPeers(groups).filter(_.getWorker.toUniqueId == victimId)
            .map(_.getUniqueId).toSet
        }
      // Layout of every committed copy before the move: unique id -> (worker, size, offsets).
      val layoutBefore = locationsWithPeers(groups).map { l =>
        (l.getUniqueId, l.getWorker.toUniqueId) ->
          (l.getStorageInfo.getFileSize, new java.util.ArrayList(l.getStorageInfo.getChunkOffsets))
      }.toMap
      if (!midStage) {
        assert(victimIds.nonEmpty)
        startDecommission()
      }

      // Without migration the worker waits for the shuffle to expire or forceExitTimeout (10min).
      assert(exited.await(2, TimeUnit.MINUTES), "decommission should finish once data moved")
      val decommissionMs = System.currentTimeMillis() - start
      assert(victim.workerStatusManager.getWorkerState() == State.Exit)
      victim.stop(CelebornExitKind.EXIT_IMMEDIATELY)
      victim.rpcEnv.shutdown()

      val after = locationsWithPeers(groups)
      assert(after.forall(_.getWorker.toUniqueId != victimId))
      victimIds.foreach { id =>
        assert(after.exists(l =>
          l.getUniqueId == id && l.getMode == PartitionLocation.Mode.REPLICA))
      }
      if (!replicate) {
        // With replication off only migration creates replica locations.
        assert(after.exists(_.getMode == PartitionLocation.Mode.REPLICA))
      }

      // A copy is on a worker that didn't hold that unique id before, and it must have the same
      // chunk boundaries as the victim's file, since skewed reads split partitions by chunk.
      val copies = after.filterNot(l =>
        layoutBefore.contains((l.getUniqueId, l.getWorker.toUniqueId)))
      assert(copies.nonEmpty)
      copies.foreach { copy =>
        val source = layoutBefore((copy.getUniqueId, victimId))
        assert(copy.getStorageInfo.getFileSize == source._1, copy)
        assert(copy.getStorageInfo.getChunkOffsets == source._2, copy)
      }
      // Mid-stage, the victim's files only hold mapper 0's one batch, so they have one chunk.
      if (!midStage) {
        assert(
          copies.exists(_.getStorageInfo.getChunkOffsets.size > 2),
          "at least one moved file should have more than one chunk")
      }

      (0 until numPartitions).foreach { partitionId =>
        val in = shuffleClient.readPartition(1, partitionId, 0, 0, 0, Int.MaxValue, metricsCallback)
        val out = new ByteArrayOutputStream()
        try IOUtils.copy(in, out)
        finally in.close()
        val read = new String(out.toByteArray, StandardCharsets.UTF_8)
        val expected = (0 until numMappers).map(payload(_, partitionId))
        assert(read.length == expected.map(_.length).sum, s"partition $partitionId")
        expected.foreach(e => assert(read.contains(e), s"partition $partitionId"))
      }
      logInfo(s"Decommission with migration took ${decommissionMs}ms, " +
        s"replicate=$replicate, midStage=$midStage.")
    } finally {
      shuffleClient.shutdown()
      lifecycleManager.stop()
    }
  }

  test("decommissioning worker hands its partitions to other workers") {
    runDecommission("app-decommission-migration", replicate = false, midStage = false)
  }

  test("decommissioning worker with replicas keeps both copies on other workers") {
    runDecommission("app-decommission-replicate", replicate = true, midStage = false)
  }

  test("decommission between mappers revives new writes and migrates committed data") {
    runDecommission("app-decommission-mid-stage", replicate = false, midStage = true)
  }

  // Each copy takes at least one 500ms chunk delay, longer than any single RPC may wait. The
  // RPCs only start, poll and commit copies, so the move still finishes.
  test("copies slower than the migration ask timeout still finish") {
    runDecommission(
      "app-decommission-slow-copy",
      replicate = false,
      midStage = false,
      extraClientConf =
        Map(CelebornConf.CLIENT_SHUFFLE_DECOMMISSION_MIGRATION_ASK_TIMEOUT.key -> "300ms"))
  }
}
