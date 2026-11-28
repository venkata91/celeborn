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

package org.apache.celeborn.client

import java.util
import java.util.concurrent.{ConcurrentHashMap, ScheduledExecutorService, TimeUnit}

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.util.control.NonFatal

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.meta.WorkerInfo
import org.apache.celeborn.common.protocol._
import org.apache.celeborn.common.protocol.message.ControlMessages.{CommitFiles, CommitFilesResponse, WorkerResource}
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.util.{PbSerDeUtils, ThreadUtils, Utils}

/**
 * Moves committed partitions off decommissioning workers so their shuffles outlive the worker.
 *
 * Each app heartbeat interval it plans moves for locations still on shutting workers, asks each
 * destination to pull its files from the source, polls the pulls, and commits and swaps each
 * file as it lands. A shuffle is released on the source once nothing in it points there.
 */
class DecommissionMigrationManager(conf: CelebornConf, lifecycleManager: LifecycleManager)
  extends Logging {

  private case class Move(
      shuffleId: Int,
      partitionId: Int,
      source: WorkerInfo,
      old: PartitionLocation,
      dest: WorkerInfo,
      newLoc: PartitionLocation,
      migrationId: Long) {
    def key: MoveKey = MoveKey(shuffleId, old.getUniqueId, source.toUniqueId)
  }

  private case class MoveKey(shuffleId: Int, uniqueId: String, sourceId: String)

  private case class Failures(attempts: Int, nextAttemptAt: Long)

  private val askTimeout = conf.clientShuffleDecommissionMigrationAskTimeout
  private val commitTimeout = conf.clientRpcCommitFilesAskTimeout
  private val maxAttempts = conf.clientShuffleDecommissionMigrationMaxAttempts
  private val retryBackoffMs = conf.clientShuffleDecommissionMigrationRetryBackoff
  private val intervalMs = conf.appHeartbeatIntervalMs
  private val appUniqueId = lifecycleManager.appUniqueId

  private val scheduler: ScheduledExecutorService =
    ThreadUtils.newDaemonSingleThreadScheduledExecutor(
      "celeborn-client-lifecycle-manager-decommission-migration")

  // Everything below is touched only from the scheduler thread.
  private var nextMigrationId = 0L
  private val inFlight = mutable.LinkedHashMap[MoveKey, Move]()
  private val failures = mutable.HashMap[MoveKey, Failures]()
  private val givenUp = mutable.HashSet[MoveKey]()
  // Shutting workers that accept releases, and ones that refuse, like graceful shutdown.
  private val accepted = mutable.HashSet[WorkerInfo]()
  private val rejected = mutable.HashSet[WorkerInfo]()
  // Shuffles the source worker no longer waits for, keyed by worker and shuffle id.
  private val released = mutable.HashSet[(String, Int)]()

  def start(): Unit = {
    scheduler.scheduleWithFixedDelay(
      new Runnable {
        override def run(): Unit =
          try {
            tick()
          } catch {
            case NonFatal(e) => logWarning("Decommission migration round failed.", e)
          }
      },
      intervalMs,
      intervalMs,
      TimeUnit.MILLISECONDS)
  }

  def stop(): Unit = {
    try {
      scheduler.submit(new Runnable {
        override def run(): Unit = abort(inFlight.values.toSeq, countFailure = false)
      }).get(askTimeout.duration.toMillis * 2, TimeUnit.MILLISECONDS)
    } catch {
      case NonFatal(e) => logWarning("Failed to cancel in-flight migrations on stop.", e)
    }
    ThreadUtils.shutdown(scheduler)
  }

  private def tick(): Unit = {
    val shutting = lifecycleManager.workerStatusTracker.shuttingWorkers.asScala.toSet
    accepted --= accepted.filterNot(shutting.contains)
    rejected --= rejected.filterNot(shutting.contains)

    // Stop work the source no longer needs: it came back, or the shuffle is gone.
    val (stale, live) = inFlight.values.toSeq.partition { m =>
      !shutting.contains(m.source) || !shuffleAlive(m.shuffleId)
    }
    abort(stale, countFailure = false)
    poll(live)

    val shuffleIds = lifecycleManager.registeredShuffle.asScala.toSeq.sorted.reverse
    shutting.filterNot(rejected.contains).foreach { worker =>
      endpointOf(worker).foreach { source =>
        if (accepted.contains(worker) || probe(source)) {
          accepted += worker
          shuffleIds.filterNot(id => released.contains((worker.toUniqueId, id))).foreach {
            shuffleId =>
              if (shuffleAlive(shuffleId)) {
                plan(source, shuffleId)
                maybeRelease(source, shuffleId)
              } else {
                // The app unregistered it, so no new reader needs it and nothing has to move.
                releaseShuffle(source, shuffleId)
              }
          }
        }
      }
    }
  }

  private def shuffleAlive(shuffleId: Int): Boolean =
    lifecycleManager.registeredShuffle.contains(shuffleId) &&
      !lifecycleManager.getUnregisterShuffleTime().containsKey(shuffleId)

  // Shutting workers come from the heartbeat without endpoints, the shuffle snapshots have them.
  private def endpointOf(worker: WorkerInfo): Option[WorkerInfo] =
    lifecycleManager.registeredShuffle.asScala.iterator.map { shuffleId =>
      Option(lifecycleManager.workerSnapshots(shuffleId))
        .flatMap(s => Option(s.get(worker.toUniqueId)))
        .map(_.workerInfo)
        .filter(_.endpoint != null)
    }.collectFirst { case Some(w) => w }

  // An empty shuffle key only asks whether the worker accepts releases.
  private def probe(source: WorkerInfo): Boolean = release(source, "")

  private def plan(source: WorkerInfo, shuffleId: Int): Unit = {
    if (lifecycleManager.getPartitionType(shuffleId) != PartitionType.REDUCE ||
      // Until stage end the worker's HARD_SPLIT replies move writers away through revive, so
      // only committed files need copying.
      !lifecycleManager.commitManager.isStageEnd(shuffleId)) {
      return
    }
    val groups = lifecycleManager.commitManager.getCommitHandler(shuffleId)
      .getReducerFileGroups(shuffleId)
    val allocated = lifecycleManager.workerSnapshots(shuffleId)
    if (groups == null || allocated == null) return

    val now = System.currentTimeMillis()
    val todo = locationsOn(groups, source).filter { case (_, old, _) =>
      val key = MoveKey(shuffleId, old.getUniqueId, source.toUniqueId)
      !inFlight.contains(key) && !givenUp.contains(key) &&
      failures.get(key).forall(_.nextAttemptAt <= now)
    }
    if (todo.isEmpty) return

    val candidates = allocated.values().asScala.map(_.workerInfo).filter { w =>
      w != source && w.endpoint != null && lifecycleManager.workerStatusTracker.workerAvailable(w)
    }.toIndexedSeq
    var next = 0
    val moves = todo.flatMap { case (partitionId, old, other) =>
      val info = old.getStorageInfo
      // Another source of the same partition may be moving at the same time.
      val busy = inFlight.values.filter(m =>
        m.shuffleId == shuffleId && m.old.getUniqueId == old.getUniqueId).map(_.dest).toSet
      val choices = candidates.filter(c =>
        (other == null || c != other.getWorker) && !busy.contains(c))
      if (info == null || info.getChunkOffsets == null || info.getChunkOffsets.isEmpty) {
        logWarning(s"Can't move ${old.getUniqueId} of shuffle $shuffleId off " +
          s"${source.readableAddress()}, it has no chunk offsets to match.")
        givenUp += MoveKey(shuffleId, old.getUniqueId, source.toUniqueId)
        None
      } else if (choices.isEmpty) {
        None
      } else {
        val dest = choices(next % choices.size)
        next += 1
        val newLoc = new PartitionLocation(
          old.getId,
          old.getEpoch,
          dest.host,
          dest.rpcPort,
          dest.pushPort,
          dest.fetchPort,
          dest.replicatePort,
          PartitionLocation.Mode.REPLICA)
        Some(Move(shuffleId, partitionId, source, old, dest, newLoc, 0L))
      }
    }
    if (moves.isEmpty) return

    val failedReserve = lifecycleManager.reserveSlots(shuffleId, slotsOf(moves)).asScala.toSet
    val (unreserved, reserved) = moves.partition(m => failedReserve.contains(m.dest))
    unreserved.foreach(m => recordFailure(m.key))
    reserved.groupBy(_.dest).foreach { case (dest, unnumbered) =>
      // The destination tags every pull in one request with the request's id.
      nextMigrationId += 1
      val destMoves = unnumbered.map(_.copy(migrationId = nextMigrationId))
      val request = PbImportPartitions.newBuilder()
        .setMigrationId(nextMigrationId)
        .setShuffleKey(Utils.makeShuffleKey(appUniqueId, shuffleId))
        .setSourceHost(source.host)
        .setSourceFetchPort(source.fetchPort)
      destMoves.foreach { m =>
        val info = m.old.getStorageInfo
        request.addPartitions(PbImportPartition.newBuilder()
          .setSourceFileName(m.old.getFileName)
          .setTarget(PbSerDeUtils.toPbPartitionLocation(m.newLoc))
          .setFileSize(info.getFileSize)
          .addAllChunkOffsets(info.getChunkOffsets))
      }
      destMoves.foreach(m => inFlight.put(m.key, m))
      if (askImport(dest, request.build()).isEmpty) {
        abort(destMoves, countFailure = true)
      } else {
        logInfo(s"Asked ${dest.readableAddress()} to pull ${destMoves.size} locations of " +
          s"shuffle $shuffleId from ${source.readableAddress()}.")
      }
    }
  }

  private def poll(moves: Seq[Move]): Unit = {
    moves.groupBy(m => (m.dest, m.shuffleId)).foreach { case ((dest, shuffleId), destMoves) =>
      val request = PbGetImportStatus.newBuilder()
        .setShuffleKey(Utils.makeShuffleKey(appUniqueId, shuffleId))
        .addAllUniqueIds(destMoves.map(_.newLoc.getUniqueId).asJava)
        .build()
      askStatus(dest, request) match {
        case None => abort(destMoves, countFailure = true)
        case Some(statuses) =>
          val byId = statuses.map(s => s.getUniqueId -> s).toMap
          val (done, rest) = destMoves.partition(m =>
            byId.get(m.newLoc.getUniqueId).exists(s =>
              s.getState == PbImportStatus.State.DONE && s.getMigrationId == m.migrationId))
          val failed = rest.filterNot(m =>
            byId.get(m.newLoc.getUniqueId).exists(s =>
              s.getState == PbImportStatus.State.RUNNING && s.getMigrationId == m.migrationId))
          failed.foreach { m =>
            logWarning(s"Pull of ${m.old.getUniqueId} of shuffle $shuffleId to " +
              s"${dest.readableAddress()} failed: ${byId.get(m.newLoc.getUniqueId)
                .map(s => s"${s.getState} ${s.getError}").getOrElse("no status")}.")
          }
          abort(failed, countFailure = true)
          if (done.nonEmpty) commitAndSwap(dest, shuffleId, done)
      }
    }
  }

  private def commitAndSwap(dest: WorkerInfo, shuffleId: Int, moves: Seq[Move]): Unit = {
    val handler = lifecycleManager.commitManager.getCommitHandler(shuffleId)
    val commit = CommitFiles(
      appUniqueId,
      shuffleId,
      util.Collections.emptyList(),
      moves.map(_.newLoc.getUniqueId).asJava,
      lifecycleManager.commitManager.getMapperAttempts(shuffleId),
      handler.nextCommitEpoch())
    val committed =
      try {
        val res = dest.endpoint.askSync[CommitFilesResponse](commit, commitTimeout)
        val ok = res.committedReplicaIds.asScala.toSet
        moves.filter(m => ok.contains(m.newLoc.getUniqueId)).flatMap { m =>
          val got = res.committedReplicaStorageInfos.get(m.newLoc.getUniqueId)
          val want = m.old.getStorageInfo
          // Readers of skewed partitions split them by chunk, so every copy needs the same chunks.
          if (got != null && got.getFileSize == want.getFileSize &&
            got.getChunkOffsets == want.getChunkOffsets) {
            m.newLoc.setStorageInfo(got)
            Some(m)
          } else {
            logWarning(s"Copy of ${m.old.getUniqueId} of shuffle $shuffleId on " +
              s"${dest.readableAddress()} doesn't match the source: ${describe(got)} vs " +
              s"${describe(want)}.")
            None
          }
        }
      } catch {
        case NonFatal(e) =>
          logWarning(s"Commit of migrated $shuffleId on ${dest.readableAddress()} failed.", e)
          Nil
      }

    val swapped = committed.filter(swap(handler.getReducerFileGroups(shuffleId), _))
    abort(moves.filterNot(swapped.contains), countFailure = true)
    swapped.foreach { m =>
      inFlight.remove(m.key)
      failures.remove(m.key)
    }
    if (swapped.nonEmpty) {
      val version = handler.bumpFileGroupVersion(shuffleId)
      handler.invalidateReducerFileGroupCache(shuffleId)
      lifecycleManager.invalidatedBroadcastGetReducerFileGroupResponse(shuffleId)
      logInfo(s"Moved ${swapped.size} locations of shuffle $shuffleId to " +
        s"${dest.readableAddress()}, file group version $version.")
    }
  }

  // Puts newLoc where old was. Looks the partition up again, since its other copy may have moved
  // since the plan.
  private def swap(
      groups: util.Map[Integer, util.Set[PartitionLocation]],
      m: Move): Boolean = {
    val current = Option(groups.get(m.partitionId)).map(_.asScala.toSeq).getOrElse(Nil)
    val entry = current.find(l => l == m.old || (l.hasPeer && l.getPeer == m.old))
    entry.exists { loc =>
      val other = if (loc == m.old) loc.getPeer else loc
      val bitmap = Option(m.old.getMapIdBitMapIfPresent)
        .orElse(Option(other).flatMap(o => Option(o.getMapIdBitMapIfPresent)))
      bitmap.foreach(m.newLoc.setMapIdBitMap)
      if (other != null) {
        m.newLoc.setPeer(other)
        other.setPeer(m.newLoc)
      }
      // Swap in a new set so a reader building a reply sees either the old or the new view.
      // When old was only a peer, the set keeps the other copy, which now points at newLoc.
      val updated = ConcurrentHashMap.newKeySet[PartitionLocation]()
      updated.addAll(current.asJava)
      if (updated.remove(m.old)) updated.add(m.newLoc)
      groups.put(m.partitionId, updated)
      true
    }
  }

  private def maybeRelease(source: WorkerInfo, shuffleId: Int): Unit = {
    if (!lifecycleManager.commitManager.isStageEnd(shuffleId)) return
    val sourceId = source.toUniqueId
    val busy = inFlight.keys.exists(k => k.shuffleId == shuffleId && k.sourceId == sourceId) ||
      givenUp.exists(k => k.shuffleId == shuffleId && k.sourceId == sourceId)
    val groups = lifecycleManager.commitManager.getCommitHandler(shuffleId)
      .getReducerFileGroups(shuffleId)
    if (!busy && (groups == null || locationsOn(groups, source).isEmpty)) {
      releaseShuffle(source, shuffleId)
    }
  }

  private def releaseShuffle(source: WorkerInfo, shuffleId: Int): Unit = {
    if (release(source, Utils.makeShuffleKey(appUniqueId, shuffleId))) {
      released += ((source.toUniqueId, shuffleId))
    }
  }

  // Cancels the pulls and drops their slots. With countFailure, the next try waits for the backoff.
  private def abort(moves: Seq[Move], countFailure: Boolean): Unit = {
    if (moves.isEmpty) return
    moves.groupBy(m => (m.dest, m.shuffleId)).foreach { case ((dest, shuffleId), destMoves) =>
      val cancel = PbCancelImport.newBuilder()
        .setShuffleKey(Utils.makeShuffleKey(appUniqueId, shuffleId))
        .addAllUniqueIds(destMoves.map(_.newLoc.getUniqueId).asJava)
        .build()
      try {
        dest.endpoint.askSync[PbImportStatusResponse](cancel, askTimeout)
      } catch {
        case NonFatal(e) =>
          logWarning(s"Cancel of pulls on ${dest.readableAddress()} failed.", e)
      }
      lifecycleManager.destroySlotsWithRetry(shuffleId, slotsOf(destMoves))
    }
    moves.foreach { m =>
      inFlight.remove(m.key)
      if (countFailure) recordFailure(m.key)
    }
  }

  private def recordFailure(key: MoveKey): Unit = {
    val attempts = failures.get(key).map(_.attempts).getOrElse(0) + 1
    if (attempts >= maxAttempts) {
      logWarning(s"Giving up moving ${key.uniqueId} of shuffle ${key.shuffleId} off " +
        s"${key.sourceId} after $attempts attempts.")
      failures.remove(key)
      givenUp += key
    } else {
      failures.put(key, Failures(attempts, System.currentTimeMillis() + retryBackoffMs))
    }
  }

  private def release(source: WorkerInfo, shuffleKey: String): Boolean = {
    val request = PbReleaseDecommissionShuffle.newBuilder().setShuffleKey(shuffleKey).build()
    try {
      val res = source.endpoint.askSync[PbReleaseDecommissionShuffleResponse](request, askTimeout)
      if (res.getStatus == StatusCode.SUCCESS.getValue) {
        true
      } else {
        logInfo(s"${source.readableAddress()} refused migration, it's not decommissioning.")
        rejected += source
        false
      }
    } catch {
      case NonFatal(e) =>
        logWarning(s"Release request to ${source.readableAddress()} failed.", e)
        false
    }
  }

  private def askImport(
      dest: WorkerInfo,
      request: PbImportPartitions): Option[Seq[PbImportStatus]] =
    askDest(dest, request)

  private def askStatus(
      dest: WorkerInfo,
      request: PbGetImportStatus): Option[Seq[PbImportStatus]] =
    askDest(dest, request)

  private def askDest(dest: WorkerInfo, request: AnyRef): Option[Seq[PbImportStatus]] = {
    try {
      val res = dest.endpoint.askSync[PbImportStatusResponse](request, askTimeout)
      if (res.getStatus == StatusCode.SUCCESS.getValue) {
        Some(res.getImportsList.asScala.toSeq)
      } else {
        logWarning(s"${dest.readableAddress()} refused ${request.getClass.getSimpleName}, " +
          "is migration enabled there?")
        None
      }
    } catch {
      case NonFatal(e) =>
        logWarning(s"${request.getClass.getSimpleName} to ${dest.readableAddress()} failed.", e)
        None
    }
  }

  private def describe(info: StorageInfo): String =
    if (info == null) "no storage info"
    else s"${info.getFileSize} bytes, chunk offsets ${info.getChunkOffsets}"

  // (partition id, location on the worker, its other copy or null), skipping DFS files since
  // readers get those straight from DFS.
  private def locationsOn(
      groups: util.Map[Integer, util.Set[PartitionLocation]],
      worker: WorkerInfo): Seq[(Int, PartitionLocation, PartitionLocation)] = {
    groups.asScala.toSeq.flatMap { case (partitionId, locs) =>
      locs.asScala.toSeq.flatMap { loc =>
        if (loc.getWorker == worker) {
          Some((partitionId.intValue(), loc, loc.getPeer))
        } else if (loc.hasPeer && loc.getPeer.getWorker == worker) {
          Some((partitionId.intValue(), loc.getPeer, loc))
        } else {
          None
        }
      }
    }.filterNot { case (_, loc, _) =>
      loc.getStorageInfo != null && loc.getStorageInfo.getType.isDFS
    }
  }

  private def slotsOf(moves: Seq[Move]): WorkerResource = {
    val slots = new WorkerResource
    moves.foreach { m =>
      slots.computeIfAbsent(
        m.dest,
        (_: WorkerInfo) =>
          (new util.LinkedList[PartitionLocation](), new util.LinkedList[PartitionLocation]()))
        ._2.add(m.newLoc)
    }
    slots
  }
}
