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
import java.util.concurrent.{ConcurrentHashMap, ExecutorService}

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

import org.apache.celeborn.client.listener.{WorkersStatus, WorkerStatusListener}
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.meta.WorkerInfo
import org.apache.celeborn.common.protocol.{PartitionLocation, PartitionType, PbMigratePartitions, PbMigratePartitionsResponse}
import org.apache.celeborn.common.protocol.message.ControlMessages.{CommitFiles, CommitFilesResponse, WorkerResource}
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.util.{PbSerDeUtils, ThreadUtils, Utils}

/**
 * Moves committed partitions off decommissioning workers so their shuffles outlive the worker.
 * The master reports decommissioning and gracefully stopping workers the same way, so this asks
 * every shutting worker and remembers the ones that refuse.
 */
class DecommissionMigrationManager(conf: CelebornConf, lifecycleManager: LifecycleManager)
  extends WorkerStatusListener with Logging {

  private case class Move(
      partitionId: Int,
      old: PartitionLocation,
      other: PartitionLocation,
      dest: WorkerInfo,
      newLoc: PartitionLocation)

  private val askTimeout = conf.clientShuffleDecommissionMigrationAskTimeout
  private val commitTimeout = conf.clientRpcCommitFilesAskTimeout
  private val appUniqueId = lifecycleManager.appUniqueId

  private val pool: ExecutorService = ThreadUtils.newDaemonSingleThreadExecutor(
    "celeborn-client-lifecycle-manager-decommission-migration")
  private val inFlight = ConcurrentHashMap.newKeySet[WorkerInfo]()
  // Shutting workers that refused, like ones in graceful shutdown.
  private val rejected = ConcurrentHashMap.newKeySet[WorkerInfo]()
  // Shuffles the source worker no longer waits for, keyed by worker and shuffle id.
  private val released = ConcurrentHashMap.newKeySet[String]()

  // Fires on every app heartbeat while any worker is shutting, so failed moves get retried there.
  override def notifyChangedWorkersStatus(status: WorkersStatus): Unit = {
    val shutting = Option(status.shutdownWorkers).getOrElse(util.Collections.emptyList())
    rejected.retainAll(shutting)
    shutting.asScala.foreach { worker =>
      if (!rejected.contains(worker) && inFlight.add(worker)) {
        pool.submit(new Runnable {
          override def run(): Unit = {
            try {
              lifecycleManager.registeredShuffle.asScala.toSeq.sorted.foreach { shuffleId =>
                if (!rejected.contains(worker) && !released.contains(
                    releaseKey(worker, shuffleId))) {
                  migrateShuffle(worker, shuffleId)
                }
              }
            } catch {
              case NonFatal(e) =>
                logWarning(s"Migration off ${worker.readableAddress()} failed, retry later.", e)
            } finally {
              inFlight.remove(worker)
            }
          }
        })
      }
    }
  }

  def stop(): Unit = {
    ThreadUtils.shutdown(pool)
  }

  private def releaseKey(worker: WorkerInfo, shuffleId: Int): String =
    s"${worker.toUniqueId}-$shuffleId"

  private def migrateShuffle(worker: WorkerInfo, shuffleId: Int): Unit = {
    val allocated = lifecycleManager.workerSnapshots(shuffleId)
    val source = if (allocated == null) null else allocated.get(worker.toUniqueId)
    if (source == null || source.workerInfo.endpoint == null ||
      lifecycleManager.getPartitionType(shuffleId) != PartitionType.REDUCE) {
      return
    }
    // Until stage end the worker's HARD_SPLIT replies move writers away through revive, so only
    // committed files need copying.
    if (!lifecycleManager.commitManager.isStageEnd(shuffleId)) {
      return
    }
    val handler = lifecycleManager.commitManager.getCommitHandler(shuffleId)
    val groups = handler.getReducerFileGroups(shuffleId)
    if (groups == null) {
      return
    }

    val candidates = allocated.values().asScala.map(_.workerInfo).filter { w =>
      w != worker && w.endpoint != null && lifecycleManager.workerStatusTracker.workerAvailable(w)
    }.toIndexedSeq
    var next = 0
    val plan = locationsOn(groups, worker).flatMap { case (partitionId, old, other) =>
      val choices = candidates.filter(c => other == null || c != other.getWorker)
      if (choices.isEmpty) {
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
        Some(Move(partitionId, old, other, dest, newLoc))
      }
    }

    if (plan.nonEmpty) {
      val failedReserve = lifecycleManager.reserveSlots(shuffleId, slotsOf(plan)).asScala.toSet
      val reserved = plan.filterNot(m => failedReserve.contains(m.dest))
      if (reserved.nonEmpty && !copyAndSwap(worker, source.workerInfo, shuffleId, reserved)) {
        return
      }
    }

    if (locationsOn(groups, worker).isEmpty) {
      val request = PbMigratePartitions.newBuilder()
        .setShuffleKey(Utils.makeShuffleKey(appUniqueId, shuffleId))
        .setReleaseShuffle(true)
        .build()
      if (ask(worker, source.workerInfo, request).isDefined) {
        released.add(releaseKey(worker, shuffleId))
      }
    }
  }

  // Returns false when the worker refused or failed, so callers skip the rest for now.
  private def copyAndSwap(
      worker: WorkerInfo,
      sourceInfo: WorkerInfo,
      shuffleId: Int,
      reserved: Seq[Move]): Boolean = {
    val request = PbMigratePartitions.newBuilder()
      .setShuffleKey(Utils.makeShuffleKey(appUniqueId, shuffleId))
    reserved.foreach { m =>
      request.putTargets(m.old.getFileName, PbSerDeUtils.toPbPartitionLocation(m.newLoc))
    }
    val response = ask(worker, sourceInfo, request.build())
    if (response.isEmpty) {
      lifecycleManager.destroySlotsWithRetry(shuffleId, slotsOf(reserved))
      return false
    }

    val migrated = response.get.getMigratedFileNamesList.asScala.toSet
    val (pushed, notPushed) = reserved.partition(m => migrated.contains(m.old.getFileName))
    val handler = lifecycleManager.commitManager.getCommitHandler(shuffleId)
    val mapperAttempts = lifecycleManager.commitManager.getMapperAttempts(shuffleId)
    val committed = pushed.groupBy(_.dest).toSeq.flatMap { case (dest, moves) =>
      val ids = moves.map(_.newLoc.getUniqueId)
      val commit = CommitFiles(
        appUniqueId,
        shuffleId,
        util.Collections.emptyList(),
        ids.asJava,
        mapperAttempts,
        handler.nextCommitEpoch())
      try {
        val res = dest.endpoint.askSync[CommitFilesResponse](commit, commitTimeout)
        val ok = res.committedReplicaIds.asScala.toSet
        moves.filter(m => ok.contains(m.newLoc.getUniqueId)).map { m =>
          m.newLoc.setStorageInfo(res.committedReplicaStorageInfos.get(m.newLoc.getUniqueId))
          m
        }
      } catch {
        case NonFatal(e) =>
          logWarning(s"Commit of migrated $shuffleId on ${dest.readableAddress()} failed.", e)
          Nil
      }
    }
    val failed = reserved.filterNot(committed.contains)
    if (failed.nonEmpty) {
      lifecycleManager.destroySlotsWithRetry(shuffleId, slotsOf(failed))
    }

    if (committed.nonEmpty) {
      val groups = handler.getReducerFileGroups(shuffleId)
      committed.groupBy(_.partitionId).foreach { case (partitionId, moves) =>
        // Swap in a new set so a reader building a reply sees either the old or the new view.
        val updated = ConcurrentHashMap.newKeySet[PartitionLocation]()
        updated.addAll(groups.get(partitionId))
        moves.foreach { m =>
          val bitmap = Option(m.old.getMapIdBitMapIfPresent)
            .orElse(Option(m.other).flatMap(o => Option(o.getMapIdBitMapIfPresent)))
          bitmap.foreach(m.newLoc.setMapIdBitMap)
          if (m.other != null) {
            m.newLoc.setPeer(m.other)
            m.other.setPeer(m.newLoc)
          }
          // When old was only a peer, the other copy stays in the set and now points at newLoc.
          if (updated.remove(m.old)) {
            updated.add(m.newLoc)
          }
        }
        groups.put(partitionId, updated)
      }
      handler.invalidateReducerFileGroupCache(shuffleId)
      lifecycleManager.invalidatedBroadcastGetReducerFileGroupResponse(shuffleId)
    }
    logInfo(s"Migrated ${committed.size} of ${reserved.size} locations of shuffle $shuffleId " +
      s"off ${worker.readableAddress()}, ${notPushed.size} failed to copy.")
    true
  }

  private def ask(
      worker: WorkerInfo,
      sourceInfo: WorkerInfo,
      request: PbMigratePartitions): Option[PbMigratePartitionsResponse] = {
    try {
      val res = sourceInfo.endpoint.askSync[PbMigratePartitionsResponse](request, askTimeout)
      if (res.getStatus == StatusCode.SUCCESS.getValue) {
        Some(res)
      } else {
        logInfo(s"${worker.readableAddress()} refused migration, it's not decommissioning.")
        rejected.add(worker)
        None
      }
    } catch {
      case NonFatal(e) =>
        logWarning(s"Migration request to ${worker.readableAddress()} failed.", e)
        None
    }
  }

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
