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

import java.io.{ByteArrayOutputStream, InputStream}
import java.nio.charset.StandardCharsets
import java.util.{Collections, IdentityHashMap}
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.function.Consumer

import scala.collection.JavaConverters._

import org.apache.commons.io.IOUtils
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually.eventually
import org.scalatest.concurrent.Futures.{interval, timeout}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.time.SpanSugar._

import org.apache.celeborn.client.{LifecycleManager, ShuffleClientImpl}
import org.apache.celeborn.client.read.{MetricsCallback, MovedPartitionReadException}
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.protocol.{PartitionLocation, StorageInfo}
import org.apache.celeborn.common.protocol.PbWorkerStatus.State
import org.apache.celeborn.common.protocol.message.ControlMessages.ReserveSlotsResponse
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.rpc.{RpcAddress, RpcCallContext}
import org.apache.celeborn.common.util.{CelebornExitKind, PbSerDeUtils, ThreadUtils, Utils}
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
      // A source waits this long before each chunk it pushes. Files written by both mappers have
      // at least two chunks, so their copies outlast the slow test's askTimeout.
      CelebornConf.TEST_WORKER_DECOMMISSION_MIGRATION_PUSH_DELAY.key -> "200ms")
    // Each test retires one worker, and the last one still needs a destination.
    val (master, _) = setupMiniClusterWithRandomPorts(workerConf = workerConf, workerNum = 9)
    masterPort = master.conf.masterPort
  }

  override def afterAll(): Unit = {
    shutdownMiniCluster()
  }

  private def unit(mapId: Int, partitionId: Int): String = s"map-$mapId-partition-$partitionId-"
  private def units(partitionId: Int): Int = 256 + partitionId * 64
  private def payload(mapId: Int, partitionId: Int): String =
    unit(mapId, partitionId) * units(partitionId)

  private def locationsWithPeers(
      groups: java.util.Map[Integer, java.util.Set[PartitionLocation]]): Seq[PartitionLocation] =
    groups.values().asScala.flatMap(_.asScala).flatMap(l => Seq(l) ++ Option(l.getPeer)).toSeq

  // Unique id and worker of every copy.
  private def placement(
      groups: java.util.Map[Integer, java.util.Set[PartitionLocation]]): Set[(String, String)] =
    locationsWithPeers(groups).map(l => (l.getUniqueId, l.getWorker.toUniqueId)).toSet

  private def liveWorkers: Seq[Worker] =
    workerInfos.keys.filter(_.workerStatusManager.getWorkerState() == State.Normal).toSeq

  /** A LifecycleManager and a client that write and read one two-mapper shuffle. */
  private class TestApp(
      val name: String,
      replicate: Boolean,
      extraClientConf: Map[String, String] = Map.empty) {
    private val clientConf = new CelebornConf()
      .set(CelebornConf.MASTER_ENDPOINTS.key, s"localhost:$masterPort")
      .set(CelebornConf.CLIENT_PUSH_REPLICATE_ENABLED.key, replicate.toString)
      .set(CelebornConf.CLIENT_PUSH_BUFFER_MAX_SIZE.key, "256K")
      .set(CelebornConf.APPLICATION_HEARTBEAT_INTERVAL.key, "1s")
      .set(CelebornConf.CLIENT_SHUFFLE_DECOMMISSION_MIGRATION_ENABLED.key, "true")
      .set(CelebornConf.CLIENT_SHUFFLE_DECOMMISSION_MIGRATION_RETRY_BACKOFF.key, "1s")
      // The payloads repeat, so compressed batches stay under one 4k chunk.
      .set(CelebornConf.SHUFFLE_COMPRESSION_CODEC.key, "none")
    extraClientConf.foreach { case (k, v) => clientConf.set(k, v) }
    val lifecycleManager = new LifecycleManager(name, clientConf)
    val shuffleClient = new ShuffleClientImpl(name, clientConf, UserIdentifier("mock", "mock"))
    shuffleClient.setupLifecycleManagerRef(lifecycleManager.self)
    private val metricsCallback = new MetricsCallback {
      override def incBytesRead(bytesRead: Long): Unit = {}
      override def incReadTime(time: Long): Unit = {}
    }

    def migrations = lifecycleManager.decommissionMigrationManager.get

    def shuffleKey(shuffleId: Int): String =
      Utils.makeShuffleKey(lifecycleManager.appUniqueId, shuffleId)

    // Each push is one batch. A batch of at least a chunk closes a chunk on the worker.
    def push(shuffleId: Int, mapId: Int, unitsPerPush: Int = Int.MaxValue): Unit =
      (0 until numPartitions).foreach { partitionId =>
        (0 until units(partitionId) by unitsPerPush).foreach { from =>
          val n = math.min(unitsPerPush, units(partitionId) - from)
          val bytes = (unit(mapId, partitionId) * n).getBytes(StandardCharsets.UTF_8)
          shuffleClient.pushData(
            shuffleId,
            mapId,
            0,
            partitionId,
            bytes,
            0,
            bytes.length,
            numMappers,
            numPartitions)
        }
      }

    /** The live worker holding the most slots of the shuffle. */
    def victim(shuffleId: Int): Worker = {
      val allocated = lifecycleManager.workerSnapshots(shuffleId)
      def slotsOn(worker: Worker): Int = Option(allocated.get(worker.workerInfo.toUniqueId))
        .map(i => i.getPrimaryPartitions().size + i.getReplicaPartitions().size).getOrElse(0)
      val victim = liveWorkers.maxBy(slotsOn)
      assert(slotsOn(victim) > 0)
      victim
    }

    def endStage(shuffleId: Int): Unit = {
      (0 until numMappers).foreach(mapId =>
        shuffleClient.mapperEnd(shuffleId, mapId, 0, numMappers, numPartitions))
      eventually(timeout(30.seconds), interval(200.millis)) {
        assert(lifecycleManager.commitManager.isStageEnd(shuffleId))
      }
    }

    def handler(shuffleId: Int) = lifecycleManager.commitManager.getCommitHandler(shuffleId)

    def groups(shuffleId: Int): java.util.Map[Integer, java.util.Set[PartitionLocation]] =
      handler(shuffleId).getReducerFileGroups(shuffleId)

    def open(shuffleId: Int, partitionId: Int): InputStream =
      shuffleClient.readPartition(shuffleId, partitionId, 0, 0, 0, Int.MaxValue, metricsCallback)

    def readAndCheck(shuffleId: Int): Unit = (0 until numPartitions).foreach { partitionId =>
      val in = open(shuffleId, partitionId)
      val out = new ByteArrayOutputStream()
      try IOUtils.copy(in, out)
      finally in.close()
      val read = new String(out.toByteArray, StandardCharsets.UTF_8)
      val expected = (0 until numMappers).map(payload(_, partitionId))
      assert(read.length == expected.map(_.length).sum, s"partition $partitionId")
      // Batches may come in any order, so count each mapper's units.
      (0 until numMappers).foreach { mapId =>
        val u = unit(mapId, partitionId)
        assert(
          read.split(java.util.regex.Pattern.quote(u), -1).length - 1 == units(partitionId),
          s"partition $partitionId, map $mapId")
      }
    }

    def close(): Unit = {
      shuffleClient.shutdown()
      lifecycleManager.stop()
    }
  }

  private def retire(victim: Worker, exited: CountDownLatch): Unit = {
    // Without migration the worker waits for the shuffle to expire or forceExitTimeout (10min).
    assert(exited.await(2, TimeUnit.MINUTES), "decommission should finish")
    assert(victim.workerStatusManager.getWorkerState() == State.Exit)
    victim.stop(CelebornExitKind.EXIT_IMMEDIATELY)
    victim.rpcEnv.shutdown()
  }

  /**
   * Runs a two-mapper shuffle and decommissions the worker holding the most slots, either after
   * the stage ends or between the two mappers, then reads every partition back.
   */
  private def runDecommission(
      name: String,
      replicate: Boolean,
      midStage: Boolean,
      extraClientConf: Map[String, String] = Map.empty): Unit = {
    val app = new TestApp(name, replicate, extraClientConf)
    try {
      app.push(1, 0)
      val victim = app.victim(1)
      val victimId = victim.workerInfo.toUniqueId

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
          assert(app.lifecycleManager.workerStatusTracker.shuttingWorkers.contains(
            victim.workerInfo))
        }
      }
      app.push(1, 1)
      app.endStage(1)
      val groups = app.groups(1)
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
      // A reply may still be serializing these, so swaps must leave them as they are.
      val setsBefore = groups.values().asScala.toList
      val peersBefore = setsBefore.flatMap(_.asScala).map(l => (l, l.getPeer))
      if (!midStage) {
        assert(victimIds.nonEmpty)
        startDecommission()
      }

      retire(victim, exited)
      val decommissionMs = System.currentTimeMillis() - start

      val after = locationsWithPeers(groups)
      assert(after.forall(_.getWorker.toUniqueId != victimId))
      peersBefore.foreach { case (l, peer) => assert(l.getPeer eq peer, l) }
      setsBefore.foreach(set => PbSerDeUtils.toPbPackedPartitionLocationsPair(set.asScala.toList))
      victimIds.foreach { id =>
        assert(after.exists(l =>
          l.getUniqueId == id && l.getMode == PartitionLocation.Mode.REPLICA))
      }
      if (!replicate) {
        // With replication off only migration creates replica locations.
        assert(after.exists(_.getMode == PartitionLocation.Mode.REPLICA))
      }

      // A copy is on a worker that didn't hold that unique id before. The source pushed it one
      // chunk per push, so it must have the victim's chunk boundaries, since skewed reads split
      // partitions by chunk.
      val copies = after.filterNot(l =>
        layoutBefore.contains((l.getUniqueId, l.getWorker.toUniqueId)))
      assert(copies.nonEmpty)
      copies.foreach { copy =>
        val source = layoutBefore((copy.getUniqueId, victimId))
        assert(copy.getStorageInfo.getFileSize == source._1, copy)
        assert(copy.getStorageInfo.getChunkOffsets == source._2, copy)
        assert(copy.getStorageInfo.getChecksum >= 0, copy)
      }
      // Mid-stage, the victim's files only hold mapper 0's one batch, so they have one chunk.
      if (!midStage) {
        assert(
          copies.exists(_.getStorageInfo.getChunkOffsets.size > 2),
          "at least one moved file should have more than one chunk")
      }

      app.readAndCheck(1)
      logInfo(s"Decommission with migration took ${decommissionMs}ms, " +
        s"replicate=$replicate, midStage=$midStage.")
    } finally {
      app.close()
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

  // Every copy pushes at least two chunks 200ms apart, longer than any single RPC may wait. The
  // RPCs only start, poll and commit copies, so the move still finishes.
  test("copies slower than the migration ask timeout still finish") {
    runDecommission(
      "app-decommission-slow-copy",
      replicate = false,
      midStage = false,
      extraClientConf =
        Map(CelebornConf.CLIENT_SHUFFLE_DECOMMISSION_MIGRATION_ASK_TIMEOUT.key -> "300ms"))
  }

  test("a copy whose checksum differs from the source is never swapped in") {
    val app = new TestApp(
      "app-decommission-bad-copy",
      replicate = false,
      Map(CelebornConf.CLIENT_SHUFFLE_DECOMMISSION_MIGRATION_MAX_ATTEMPTS.key -> "2"))
    try {
      (0 until numMappers).foreach(app.push(1, _))
      val victim = app.victim(1)
      app.endStage(1)
      val groups = app.groups(1)
      val before = placement(groups)
      val onVictim = before.count(_._2 == victim.workerInfo.toUniqueId)
      assert(onVictim > 0)

      // The victim flips a byte in the first chunk of every copy. Size and offsets still match.
      victim.conf.set(CelebornConf.TEST_WORKER_DECOMMISSION_MIGRATION_CORRUPT_PUSH.key, "true")
      val exited = TargetedDecommissionSignalChecker.decommission(victim)
      // Each location gets two tries, then stays on the victim.
      eventually(timeout(2.minutes), interval(500.millis)) {
        assert(app.migrations.gaveUpMoves.get == onVictim)
      }
      assert(app.migrations.refusedSwaps.get >= onVictim)
      assert(placement(groups) == before, "no copy should be swapped in")
      assert(app.handler(1).fileGroupVersion(1) == 0)
      // Refused copies are destroyed on their destinations.
      eventually(timeout(30.seconds), interval(200.millis)) {
        assert(liveWorkers.forall(_.partitionMigrator.tagged(app.shuffleKey(1)) == 0))
      }
      app.readAndCheck(1)
      assert(exited.getCount == 1, "the victim still waits for its locations")

      // Once the app drops the shuffle, the victim has nothing to wait for.
      app.lifecycleManager.unregisterShuffle(1)
      retire(victim, exited)
    } finally {
      app.close()
    }
  }

  test("a DFS file on the worker keeps its shuffle from being released") {
    val app = new TestApp("app-decommission-dfs", replicate = false)
    try {
      (0 until numMappers).foreach(app.push(1, _))
      val victim = app.victim(1)
      val victimId = victim.workerInfo.toUniqueId
      app.endStage(1)
      val groups = app.groups(1)
      val shuffleKey = app.shuffleKey(1)
      // Readers of a DFS file still open a stream on its worker, which answers PARTITION_MOVED
      // once released.
      val dfs = locationsWithPeers(groups).find(_.getWorker.toUniqueId == victimId).get
      val local = dfs.getStorageInfo
      dfs.setStorageInfo(new StorageInfo(
        StorageInfo.Type.HDFS,
        local.getMountPoint,
        local.isFinalResult,
        local.getFilePath,
        local.availableStorageTypes,
        local.getFileSize,
        local.getChunkOffsets))

      val exited = TargetedDecommissionSignalChecker.decommission(victim)
      eventually(timeout(2.minutes), interval(500.millis)) {
        assert(locationsWithPeers(groups).filter(_.getWorker.toUniqueId == victimId) == Seq(dfs))
      }
      // A few more rounds, and the shuffle is still held.
      Thread.sleep(3000)
      assert(!victim.partitionMigrator.releasedShuffleKeys.contains(shuffleKey))
      assert(exited.getCount == 1)

      // As a local file it moves, and the worker can go.
      dfs.setStorageInfo(local)
      retire(victim, exited)
      assert(locationsWithPeers(groups).forall(_.getWorker.toUniqueId != victimId))
      app.readAndCheck(1)
    } finally {
      app.close()
    }
  }

  test("a reader cut off mid-file fails its task rather than the stage") {
    val app = new TestApp(
      "app-decommission-mid-read",
      replicate = false,
      Map(
        // One chunk in flight, so most of the file is still unread when the worker goes.
        CelebornConf.CLIENT_FETCH_MAX_REQS_IN_FLIGHT.key -> "1",
        CelebornConf.CLIENT_FETCH_MAX_RETRIES_FOR_EACH_REPLICA.key -> "1",
        "celeborn.data.io.retryWait" -> "100ms"))
    try {
      // About 4.5k per push, so each push closes a chunk.
      (0 until numMappers).foreach(app.push(1, _, unitsPerPush = 250))
      val victim = app.victim(1)
      val victimId = victim.workerInfo.toUniqueId
      app.endStage(1)
      val (partitionId, loc) = app.groups(1).asScala.toSeq
        .flatMap { case (id, locs) => locs.asScala.map(l => (id.intValue(), l)) }
        .filter(_._2.getWorker.toUniqueId == victimId)
        .maxBy(_._2.getStorageInfo.getChunkOffsets.size)
      assert(loc.getStorageInfo.getChunkOffsets.size > 4, loc)
      // The stream's first file is then the one on the victim.
      assert(app.groups(1).get(partitionId).size == 1)

      val in = app.open(1, partitionId)
      try {
        assert(in.read() >= 0)
        // The worker stops waiting for the paused reader after a second.
        victim.conf.set(CelebornConf.TEST_WORKER_DECOMMISSION_MIGRATION_PUSH_DELAY.key, "0ms")
        victim.conf.set(CelebornConf.WORKER_DECOMMISSION_MIGRATION_STREAM_IDLE_TIMEOUT.key, "1s")
        retire(victim, TargetedDecommissionSignalChecker.decommission(victim))
        // The reader doesn't switch to the copy. Its task fails without a fetch failure.
        intercept[MovedPartitionReadException](IOUtils.copy(in, new ByteArrayOutputStream()))
      } finally {
        in.close()
      }
      // A new reader, like the task's retry, reads the copy.
      app.readAndCheck(1)
    } finally {
      app.close()
    }
  }

  test("a shuffle marked invalid after a fetch failure cancels its moves") {
    val app = new TestApp("app-decommission-invalid", replicate = false)
    try {
      // Register the shuffle the way Spark does, so a fetch failure can mark it invalid.
      app.lifecycleManager.registerShuffleTrackerCallback(new Consumer[Integer] {
        override def accept(appShuffleId: Integer): Unit = {}
      })
      val shuffleId: Int = app.shuffleClient.getShuffleId(0, "0-0", true, false)._1
      (0 until numMappers).foreach(app.push(shuffleId, _))
      val victim = app.victim(shuffleId)
      app.endStage(shuffleId)
      val groups = app.groups(shuffleId)
      val before = placement(groups)
      val shuffleKey = app.shuffleKey(shuffleId)

      // Slow copies, so they're still running when the shuffle turns invalid.
      victim.conf.set(CelebornConf.TEST_WORKER_DECOMMISSION_MIGRATION_PUSH_DELAY.key, "2s")
      val exited = TargetedDecommissionSignalChecker.decommission(victim)
      eventually(timeout(30.seconds), interval(200.millis)) {
        assert(victim.partitionMigrator.copiesOf(shuffleKey) > 0)
      }
      assert(app.shuffleClient.reportShuffleFetchFailure(0, shuffleId, 0L))

      // Nothing waits for the copies: they're cancelled and the victim is released.
      eventually(timeout(30.seconds), interval(200.millis)) {
        assert(victim.partitionMigrator.releasedShuffleKeys.contains(shuffleKey))
      }
      assert(app.migrations.cancelledMoves.get > 0)
      assert(victim.partitionMigrator.copiesOf(shuffleKey) == 0)
      eventually(timeout(30.seconds), interval(200.millis)) {
        assert(liveWorkers.forall(_.partitionMigrator.tagged(shuffleKey) == 0))
      }
      retire(victim, exited)
      assert(placement(groups) == before, "no copy should be swapped in")
      assert(app.handler(shuffleId).fileGroupVersion(shuffleId) == 0)
    } finally {
      app.close()
    }
  }

  test("a migration reserve that runs after its destroy is refused") {
    val migrator = liveWorkers.head.partitionMigrator
    val shuffleKey = "app-decommission-late-reserve-1"
    val loc = new PartitionLocation(0, 0, "localhost", 1, 2, 3, 4, PartitionLocation.Mode.REPLICA)
    val replies = new java.util.ArrayList[Any]()
    val context = new RpcCallContext {
      override def reply(response: Any): Unit = replies.add(response)
      override def sendFailure(e: Throwable): Unit = throw e
      override def senderAddress: RpcAddress = null
    }
    var reserves = 0

    // The worker runs messages concurrently, so the destroy that follows a timed-out reserve can
    // run first.
    assert(migrator.untag(shuffleKey, 7L, Collections.singletonList(loc.getUniqueId)).isEmpty)
    migrator.reserveTagged(context, shuffleKey, 7L, Seq(loc)) { reserves += 1; true }
    assert(reserves == 0)
    assert(replies.asScala.map(_.asInstanceOf[ReserveSlotsResponse].status) ==
      Seq(StatusCode.RESERVE_SLOTS_FAILED))
    assert(!migrator.isTagged(shuffleKey, loc.getUniqueId))

    // A later move of the same partition can still come here.
    migrator.reserveTagged(context, shuffleKey, 8L, Seq(loc)) { reserves += 1; true }
    assert(reserves == 1)
    assert(migrator.isTagged(shuffleKey, loc.getUniqueId))
    migrator.cleanup(Collections.singleton(shuffleKey))
    assert(migrator.tagged(shuffleKey) == 0)
  }
}
