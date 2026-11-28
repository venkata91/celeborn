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
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.util.control.NonFatal

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.meta.WorkerInfo
import org.apache.celeborn.common.protocol._
import org.apache.celeborn.common.protocol.message.ControlMessages.{CommitFiles, CommitFilesResponse, DestroyWorkerSlots, WorkerResource}
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.util.{PbSerDeUtils, ThreadUtils, Utils}

/**
 * Moves committed partitions off decommissioning workers so their shuffles outlive the worker.
 *
 * Each app heartbeat interval it plans moves for locations still on shutting workers. For each
 * one it reserves a disk-only replica slot on another worker, tagged with a migration id, and
 * asks the source to push the file there. It polls the source, then commits the copy, checks it
 * against the source and swaps it in. A shuffle is released on the source once nothing in it
 * points there.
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
    def key: MoveKey = MoveKey(shuffleId, old.getUniqueId)
    def sourceKey: SourceKey = SourceKey(shuffleId, old.getUniqueId, source.toUniqueId)
  }

  // At most one move per partition copy at a time, whichever worker it moves from.
  private case class MoveKey(shuffleId: Int, uniqueId: String)
  private case class SourceKey(shuffleId: Int, uniqueId: String, sourceId: String)

  private case class Failures(attempts: Int, nextAttemptAt: Long, tried: Set[WorkerInfo])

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
  private var nextDest = 0
  private val inFlight = mutable.LinkedHashMap[MoveKey, Move]()
  private val failures = mutable.HashMap[SourceKey, Failures]()
  private val givenUp = mutable.HashSet[SourceKey]()
  // Shutting workers that accept releases, and ones that refuse, like graceful shutdown.
  private val accepted = mutable.HashSet[WorkerInfo]()
  private val rejected = mutable.HashSet[WorkerInfo]()
  // Shuffles the source worker no longer waits for, keyed by worker and shuffle id.
  private val released = mutable.HashSet[(String, Int)]()
  // Workers an RPC failed on this round. The rest of the round skips them, so a hung worker
  // costs one timeout per round rather than one per request.
  private val unreachable = mutable.HashSet[WorkerInfo]()

  // For tests.
  private[celeborn] val refusedSwaps = new AtomicInteger()
  private[celeborn] val cancelledMoves = new AtomicInteger()
  private[celeborn] val gaveUpMoves = new AtomicInteger()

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
    unreachable.clear()
    accepted --= accepted.filterNot(shutting.contains)
    rejected --= rejected.filterNot(shutting.contains)
    // A worker that comes back and shuts down again starts over, so does a new shuffle.
    val shuttingIds = shutting.map(_.toUniqueId)
    def current(workerId: String, shuffleId: Int): Boolean =
      shuttingIds.contains(workerId) && lifecycleManager.registeredShuffle.contains(shuffleId)
    released --= released.filterNot { case (w, id) => current(w, id) }
    givenUp --= givenUp.filterNot(k => current(k.sourceId, k.shuffleId))
    failures --= failures.keys.filterNot(k => current(k.sourceId, k.shuffleId)).toSeq

    // Stop work nobody needs: the source came back, or the shuffle is gone or failed.
    val (stale, live) = inFlight.values.toSeq.partition { m =>
      !shutting.contains(m.source) || !shuffleAlive(m.shuffleId)
    }
    if (stale.nonEmpty) {
      logInfo(s"Cancel ${stale.size} moves whose source is back or whose shuffle is gone " +
        s"or invalid: ${stale.map(m => s"${m.shuffleId}-${m.old.getUniqueId}").mkString(",")}.")
    }
    abort(stale, countFailure = false)
    cancelledMoves.addAndGet(stale.size)
    poll(live)

    val shuffleIds = lifecycleManager.registeredShuffle.asScala.toSeq.sorted.reverse
    shutting.filterNot(rejected.contains).foreach { worker =>
      endpointOf(worker).foreach { source =>
        if (accepted.contains(worker) || probe(source)) {
          accepted += worker
          // Once a request to the worker fails, the rest waits for the next round.
          shuffleIds.iterator
            .filterNot(id => released.contains((worker.toUniqueId, id)))
            .takeWhile(_ => !unreachable.contains(source))
            .foreach { shuffleId =>
              if (shuffleAlive(shuffleId)) {
                plan(source, shuffleId)
                maybeRelease(source, shuffleId)
              } else {
                // Unregistered, or marked failed after a fetch failure. Either way no new reader
                // needs it, so nothing has to move.
                releaseShuffle(source, shuffleId)
              }
            }
        }
      }
    }
  }

  private def registered(shuffleId: Int): Boolean =
    lifecycleManager.registeredShuffle.contains(shuffleId) &&
      !lifecycleManager.getUnregisterShuffleTime().containsKey(shuffleId)

  private def shuffleAlive(shuffleId: Int): Boolean =
    registered(shuffleId) && lifecycleManager.withShuffleIdLock(shuffleId)(valid => valid)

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
      // Not copied, see maybeRelease.
      val dfs = old.getStorageInfo != null && old.getStorageInfo.getType.isDFS
      val key = SourceKey(shuffleId, old.getUniqueId, source.toUniqueId)
      !dfs && !inFlight.contains(MoveKey(shuffleId, old.getUniqueId)) &&
      !givenUp.contains(key) && failures.get(key).forall(_.nextAttemptAt <= now)
    }
    if (todo.isEmpty) return

    val candidates = allocated.values().asScala.map(_.workerInfo).filter { w =>
      w != source && w.endpoint != null && !unreachable.contains(w) &&
      lifecycleManager.workerStatusTracker.workerAvailable(w)
    }.toIndexedSeq
    nextMigrationId += 1
    val migrationId = nextMigrationId
    val moves = todo.flatMap { case (partitionId, old, other) =>
      val info = old.getStorageInfo
      val key = SourceKey(shuffleId, old.getUniqueId, source.toUniqueId)
      // Never put a second copy of the partition on a worker that holds one.
      val allowed = candidates.filter(c => other == null || c != other.getWorker)
      // Prefer a worker this partition hasn't failed on yet.
      val tried = failures.get(key).map(_.tried).getOrElse(Set.empty)
      val choices = Some(allowed.filterNot(tried.contains)).filter(_.nonEmpty).getOrElse(allowed)
      if (info == null || info.getChunkOffsets == null || info.getChunkOffsets.isEmpty) {
        logWarning(s"Can't move ${old.getUniqueId} of shuffle $shuffleId off " +
          s"${source.readableAddress()}, it has no chunk offsets to match.")
        givenUp += key
        None
      } else if (choices.isEmpty) {
        None
      } else {
        val dest = choices(nextDest % choices.size)
        nextDest += 1
        val newLoc = new PartitionLocation(
          old.getId,
          old.getEpoch,
          dest.host,
          dest.rpcPort,
          dest.pushPort,
          dest.fetchPort,
          dest.replicatePort,
          PartitionLocation.Mode.REPLICA)
        // Disk only. A memory file would get its own chunk layout.
        newLoc.setStorageInfo(
          new StorageInfo("", StorageInfo.Type.MEMORY, StorageInfo.LOCAL_DISK_MASK))
        Some(Move(shuffleId, partitionId, source, old, dest, newLoc, migrationId))
      }
    }
    if (moves.isEmpty) return

    val failedReserve =
      lifecycleManager.reserveSlots(shuffleId, slotsOf(moves), migrationId = migrationId)
        .asScala.toSet
    val (unreserved, reserved) = moves.partition(m => failedReserve.contains(m.dest))
    // A reserve that timed out may still go through, and nothing else would drop its tagged slot.
    destroyOnce(unreserved)
    unreserved.foreach(m => recordFailure(m))
    if (reserved.isEmpty) return

    val request = PbStartMigration.newBuilder()
      .setMigrationId(migrationId)
      .setShuffleKey(Utils.makeShuffleKey(appUniqueId, shuffleId))
    reserved.foreach { m =>
      val info = m.old.getStorageInfo
      request.addFiles(PbMigrationFile.newBuilder()
        .setFileName(m.old.getFileName)
        .setTarget(PbSerDeUtils.toPbPartitionLocation(m.newLoc))
        .setFileSize(info.getFileSize)
        .addAllChunkOffsets(info.getChunkOffsets))
    }
    reserved.foreach(m => inFlight.put(m.key, m))
    ask(source, request.build()) match {
      case None => abort(reserved, countFailure = true)
      case Some(statuses) =>
        val byId = statuses.map(s => s.getUniqueId -> s).toMap
        // The source keeps a newer move of the same file and refuses an older one.
        val refused = reserved.filterNot(m =>
          byId.get(m.newLoc.getUniqueId).exists(_.getMigrationId == migrationId))
        abort(refused, countFailure = true)
        logInfo(s"Asked ${source.readableAddress()} to copy ${reserved.size - refused.size} " +
          s"locations of shuffle $shuffleId, migration $migrationId, to " +
          s"${reserved.map(_.dest.readableAddress()).distinct.mkString(", ")}.")
    }
  }

  private def poll(moves: Seq[Move]): Unit = {
    val committed = mutable.ArrayBuffer[Move]()
    moves.groupBy(m => (m.source, m.shuffleId)).foreach { case ((source, shuffleId), group) =>
      val request = PbGetMigrationStatus.newBuilder()
        .setShuffleKey(Utils.makeShuffleKey(appUniqueId, shuffleId))
        .addAllUniqueIds(group.map(_.newLoc.getUniqueId).asJava)
        .build()
      ask(source, request) match {
        case None => abort(group, countFailure = true)
        case Some(statuses) =>
          val byId = statuses.map(s => s.getUniqueId -> s).toMap
          def stateOf(m: Move): Option[PbMigrationStatus] =
            byId.get(m.newLoc.getUniqueId).filter(_.getMigrationId == m.migrationId)
          val done = group.flatMap(m =>
            stateOf(m).filter(_.getState == PbMigrationStatus.State.DONE).map(s =>
              (m, s.getChecksum)))
          val failed = group.filter(m =>
            !stateOf(m).exists(s =>
              s.getState == PbMigrationStatus.State.DONE ||
                s.getState == PbMigrationStatus.State.RUNNING ||
                s.getState == PbMigrationStatus.State.PENDING))
          failed.foreach { m =>
            logWarning(s"Copy of ${m.old.getUniqueId} of shuffle $shuffleId from " +
              s"${source.readableAddress()} to ${m.dest.readableAddress()} failed: " +
              byId.get(m.newLoc.getUniqueId).map(s => s"${s.getState} ${s.getError}")
                .getOrElse("no status"))
          }
          abort(failed, countFailure = true)
          done.groupBy(_._1.dest).foreach { case (dest, copied) =>
            committed ++= commit(dest, shuffleId, copied)
          }
      }
    }
    // One version bump per shuffle per round. Each bump retires the broadcast and destroys the
    // one before it, so a second bump in the same round could destroy a broadcast an executor
    // is still fetching.
    committed.toSeq.groupBy(_.shuffleId).foreach { case (shuffleId, verified) =>
      swapAll(shuffleId, verified)
    }
  }

  // Commits the copies on dest and returns the ones that match their source. Aborts the rest.
  private def commit(dest: WorkerInfo, shuffleId: Int, copied: Seq[(Move, Long)]): Seq[Move] = {
    val moves = copied.map(_._1)
    val handler = lifecycleManager.commitManager.getCommitHandler(shuffleId)
    val commit = CommitFiles(
      appUniqueId,
      shuffleId,
      util.Collections.emptyList(),
      moves.map(_.newLoc.getUniqueId).asJava,
      lifecycleManager.commitManager.getMapperAttempts(shuffleId),
      handler.nextCommitEpoch())
    val verified =
      try {
        if (unreachable.contains(dest)) {
          throw new IllegalStateException("an earlier request to it failed this round")
        }
        val res = dest.endpoint.askSync[CommitFilesResponse](commit, commitTimeout)
        val ok = res.committedReplicaIds.asScala.toSet
        copied.filter { case (m, _) => ok.contains(m.newLoc.getUniqueId) }.flatMap {
          case (m, sourceChecksum) =>
            val got = res.committedReplicaStorageInfos.get(m.newLoc.getUniqueId)
            val want = m.old.getStorageInfo
            // Readers of skewed partitions split them by chunk, so every copy needs the same
            // chunks. The checksum catches bytes that changed on the way.
            val mismatch =
              if (got == null) Some("no storage info")
              else if (got.getType != StorageInfo.Type.HDD && got.getType != StorageInfo.Type.SSD)
                Some(s"type ${got.getType}")
              else if (got.getFileSize != want.getFileSize || got.getChunkOffsets != want.getChunkOffsets)
                Some(s"${describe(got)} vs ${describe(want)}")
              else if (got.getChecksum < 0 || got.getChecksum != sourceChecksum)
                Some(s"checksum ${got.getChecksum} vs $sourceChecksum")
              else None
            mismatch match {
              case Some(why) =>
                refusedSwaps.incrementAndGet()
                logWarning(s"Refuse swap of ${m.old.getUniqueId} of shuffle $shuffleId, the " +
                  s"copy on ${dest.readableAddress()} doesn't match the source: $why.")
                None
              case None =>
                m.newLoc.setStorageInfo(got)
                Some(m)
            }
        }
      } catch {
        case NonFatal(e) =>
          unreachable += dest
          logWarning(s"Commit of migrated $shuffleId on ${dest.readableAddress()} failed.", e)
          Nil
      }
    abort(moves.filterNot(verified.contains), countFailure = true)
    verified
  }

  private def swapAll(shuffleId: Int, verified: Seq[Move]): Unit = {
    val handler = lifecycleManager.commitManager.getCommitHandler(shuffleId)
    // The fetch failure handler marks a shuffle invalid under the same lock, so a swap never
    // lands in a shuffle that's being recomputed.
    val (swapped, version) = lifecycleManager.withShuffleIdLock(shuffleId) { valid =>
      if (valid && registered(shuffleId)) {
        val s = verified.filter(swap(handler.getReducerFileGroups(shuffleId), _))
        (s, if (s.nonEmpty) handler.bumpFileGroupVersion(shuffleId) else 0L)
      } else {
        (Nil, 0L)
      }
    }
    abort(verified.filterNot(swapped.contains), countFailure = true)
    swapped.foreach { m =>
      inFlight.remove(m.key)
      failures.remove(m.sourceKey)
    }
    if (swapped.nonEmpty) {
      // Readers ask again on PARTITION_MOVED, so drop replies built before the swap before the
      // source is released.
      handler.invalidateReducerFileGroupCache(shuffleId)
      logInfo(s"Moved ${swapped.size} locations of shuffle $shuffleId to " +
        s"${swapped.map(_.dest.readableAddress()).distinct.mkString(", ")}, " +
        s"file group version $version.")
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
      val oldIsPeer = loc != m.old
      // A copy of the other location, since a reply may be serializing the current set and
      // looks every peer up in it.
      val other =
        Option(if (oldIsPeer) loc else loc.getPeer).map(new PartitionLocation(_)).orNull
      // The copy's worker only saw the first map id of each push, so take the source's bitmap.
      val bitmap = Option(m.old.getMapIdBitMapIfPresent)
        .orElse(Option(other).flatMap(o => Option(o.getMapIdBitMapIfPresent)))
      bitmap.foreach(m.newLoc.setMapIdBitMap)
      if (other != null) {
        m.newLoc.setPeer(other)
        other.setPeer(m.newLoc)
      }
      // Swap in a new set so a reader building a reply sees either the old or the new view.
      val updated = ConcurrentHashMap.newKeySet[PartitionLocation]()
      updated.addAll(current.asJava)
      if (oldIsPeer) {
        updated.remove(loc)
        updated.add(other)
      } else {
        updated.remove(m.old)
        updated.add(m.newLoc)
      }
      groups.put(m.partitionId, updated)
      true
    }
  }

  private def maybeRelease(source: WorkerInfo, shuffleId: Int): Unit = {
    if (!lifecycleManager.commitManager.isStageEnd(shuffleId)) return
    val sourceId = source.toUniqueId
    val busy = inFlight.values.exists(m => m.shuffleId == shuffleId && m.source == source) ||
      givenUp.exists(k => k.shuffleId == shuffleId && k.sourceId == sourceId)
    val groups = lifecycleManager.commitManager.getCommitHandler(shuffleId)
      .getReducerFileGroups(shuffleId)
    // DFS files stay too: their readers still open a stream on the source for the file's
    // metadata, so the source has to stay until the shuffle goes.
    if (!busy && (groups == null || locationsOn(groups, source).isEmpty)) {
      releaseShuffle(source, shuffleId)
    }
  }

  private def releaseShuffle(source: WorkerInfo, shuffleId: Int): Unit = {
    if (release(source, Utils.makeShuffleKey(appUniqueId, shuffleId))) {
      released += ((source.toUniqueId, shuffleId))
    }
  }

  // Cancels the copies on the source and drops the tagged slots on the destination. With
  // countFailure, the next try waits for the backoff and prefers another destination.
  private def abort(moves: Seq[Move], countFailure: Boolean): Unit = {
    if (moves.isEmpty) return
    moves.groupBy(m => (m.source, m.shuffleId, m.migrationId)).foreach {
      case ((source, shuffleId, migrationId), group) =>
        val cancel = PbCancelMigration.newBuilder()
          .setShuffleKey(Utils.makeShuffleKey(appUniqueId, shuffleId))
          .setMigrationId(migrationId)
          .addAllUniqueIds(group.map(_.newLoc.getUniqueId).asJava)
          .build()
        // A worker that failed a request this round may only be slow, so it still gets the
        // cancel and the destroy, without waiting for the reply.
        if (unreachable.contains(source)) tell(source, cancel) else ask(source, cancel)
    }
    val (slow, reachable) = moves.partition(m => unreachable.contains(m.dest))
    reachable.groupBy(m => (m.shuffleId, m.migrationId)).foreach {
      case ((shuffleId, migrationId), group) =>
        lifecycleManager.destroySlotsWithRetry(shuffleId, slotsOf(group), migrationId)
    }
    destroyOnce(slow)
    moves.foreach { m =>
      inFlight.remove(m.key)
      if (countFailure) recordFailure(m)
    }
  }

  private def destroyOnce(moves: Seq[Move]): Unit =
    moves.groupBy(m => (m.dest, m.shuffleId, m.migrationId)).foreach {
      case ((dest, shuffleId, migrationId), group) =>
        tell(
          dest,
          DestroyWorkerSlots(
            Utils.makeShuffleKey(appUniqueId, shuffleId),
            util.Collections.emptyList(),
            group.map(_.newLoc.getUniqueId).asJava,
            mockFailure = false,
            migrationId = migrationId))
    }

  private def tell(worker: WorkerInfo, message: AnyRef): Unit =
    try {
      worker.endpoint.ask[AnyRef](message)
    } catch {
      case NonFatal(e) =>
        logWarning(s"${message.getClass.getSimpleName} to ${worker.readableAddress()} failed.", e)
    }

  private def recordFailure(m: Move): Unit = {
    val key = m.sourceKey
    val previous = failures.get(key)
    val attempts = previous.map(_.attempts).getOrElse(0) + 1
    if (attempts >= maxAttempts) {
      logWarning(s"Giving up moving ${key.uniqueId} of shuffle ${key.shuffleId} off " +
        s"${key.sourceId} after $attempts attempts.")
      failures.remove(key)
      givenUp += key
      gaveUpMoves.incrementAndGet()
    } else {
      val tried = previous.map(_.tried).getOrElse(Set.empty) + m.dest
      failures.put(key, Failures(attempts, System.currentTimeMillis() + retryBackoffMs, tried))
    }
  }

  private def release(source: WorkerInfo, shuffleKey: String): Boolean = {
    if (unreachable.contains(source)) return false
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
        unreachable += source
        logWarning(s"Release request to ${source.readableAddress()} failed.", e)
        false
    }
  }

  private def ask(source: WorkerInfo, request: AnyRef): Option[Seq[PbMigrationStatus]] = {
    if (unreachable.contains(source)) return None
    try {
      val res = source.endpoint.askSync[PbMigrationStatusResponse](request, askTimeout)
      if (res.getStatus == StatusCode.SUCCESS.getValue) {
        Some(res.getFilesList.asScala.toSeq)
      } else {
        logWarning(s"${source.readableAddress()} refused ${request.getClass.getSimpleName}, " +
          "is it still decommissioning with migration enabled?")
        None
      }
    } catch {
      case NonFatal(e) =>
        unreachable += source
        logWarning(s"${request.getClass.getSimpleName} to ${source.readableAddress()} failed.", e)
        None
    }
  }

  private def describe(info: StorageInfo): String =
    s"${info.getFileSize} bytes, chunk offsets ${info.getChunkOffsets}"

  // (partition id, location on the worker, its other copy or null).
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
