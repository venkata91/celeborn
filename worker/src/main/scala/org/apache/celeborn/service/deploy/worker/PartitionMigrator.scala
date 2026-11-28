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

package org.apache.celeborn.service.deploy.worker

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.{Paths, StandardOpenOption}
import java.util.{List => JList, Set => JSet}
import java.util.concurrent.{CompletableFuture, ConcurrentHashMap, ExecutorService, Semaphore, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong, AtomicReference}
import java.util.zip.CRC32

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

import io.netty.buffer.Unpooled

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.meta.{DeviceInfo, DiskFileInfo}
import org.apache.celeborn.common.network.buffer.NettyManagedBuffer
import org.apache.celeborn.common.network.client.RpcResponseCallback
import org.apache.celeborn.common.network.protocol.PushData
import org.apache.celeborn.common.protocol._
import org.apache.celeborn.common.protocol.PbWorkerStatus.State
import org.apache.celeborn.common.protocol.message.ControlMessages.ReserveSlotsResponse
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.rpc.RpcCallContext
import org.apache.celeborn.common.util.{JavaUtils, PbSerDeUtils, ThreadUtils}

/**
 * Both ends of decommission migration.
 *
 * On a decommissioning worker it copies committed files to replica slots the LifecycleManager
 * reserved elsewhere, one REPLICA PushData per source chunk, so the copy gets the same chunk
 * offsets. It also tracks the shuffles the LifecycleManager has released, so decommission stops
 * waiting for them and fetches for them get PARTITION_MOVED.
 *
 * On a destination worker it tags the slots a migration reserved, so only that migration can
 * destroy them, and checksums them at commit.
 */
private[worker] class PartitionMigrator(conf: CelebornConf, worker: Worker) extends Logging {
  private val enabled = conf.workerDecommissionMigrationEnabled
  private val filesPerDisk = conf.workerDecommissionMigrationFilesPerDisk
  private val pushesPerFile = conf.workerDecommissionMigrationPushesPerFile
  private val pushTimeoutMs = conf.pushDataTimeoutMs
  // Fetch stream ids are never negative, so pins can't clash with them.
  private val pinStreamIds = new AtomicLong(-1L)

  val releasedShuffleKeys: JSet[String] = ConcurrentHashMap.newKeySet[String]()

  // Source side, keyed by shuffle key and unique id.
  private val copies = new ConcurrentHashMap[String, CopyTask]()
  // One pool per source disk, so each disk reads at most filesPerDisk files at a time.
  private val pools = new ConcurrentHashMap[String, ExecutorService]()

  // Destination side: migration id of each slot a migration reserved.
  private val tags = new ConcurrentHashMap[String, java.lang.Long]()
  // Slots a migration destroyed before reserving them. The controller runs messages concurrently,
  // so a reserve that timed out can run after the destroy that followed it.
  private val destroyedEarly = ConcurrentHashMap.newKeySet[String]()
  private val reserveLock = new Object
  // A checksum reads the whole copy, so it runs here rather than on the commit pool.
  private val checksumPool = ThreadUtils.newDaemonCachedThreadPool(
    "worker-decommission-checksum",
    filesPerDisk * math.max(1, worker.storageManager.mountPoints.size))

  private def key(shuffleKey: String, uniqueId: String): String = s"$shuffleKey-$uniqueId"

  private def key(shuffleKey: String, uniqueId: String, migrationId: Long): String =
    s"$shuffleKey-$uniqueId-$migrationId"

  def handleRelease(context: RpcCallContext, request: PbReleaseDecommissionShuffle): Unit = {
    val state = worker.workerStatusManager.getWorkerState()
    val status =
      if (enabled && state == State.InDecommission) {
        // An empty key is the LifecycleManager asking whether we take releases at all.
        if (!request.getShuffleKey.isEmpty) {
          releasedShuffleKeys.add(request.getShuffleKey)
          logInfo(s"Released ${request.getShuffleKey} for decommission, its locations moved.")
        }
        StatusCode.SUCCESS
      } else {
        logInfo(s"Reject release of ${request.getShuffleKey}, enabled $enabled, state $state.")
        StatusCode.REQUEST_FAILED
      }
    context.reply(
      PbReleaseDecommissionShuffleResponse.newBuilder().setStatus(status.getValue).build())
  }

  def handleStart(context: RpcCallContext, request: PbStartMigration): Unit = {
    val state = worker.workerStatusManager.getWorkerState()
    if (!enabled || state != State.InDecommission) {
      logInfo(s"Reject migration of ${request.getShuffleKey}, enabled $enabled, state $state.")
      context.reply(response(StatusCode.REQUEST_FAILED, Nil))
      return
    }
    val shuffleKey = request.getShuffleKey
    val tasks = request.getFilesList.asScala.map { file =>
      val target = PbSerDeUtils.fromPbPartitionLocation(file.getTarget)
      // A retry or late duplicate of a request we already have keeps the existing task.
      val task = copies.compute(
        key(shuffleKey, target.getUniqueId),
        (_, existing) =>
          if (existing != null && existing.migrationId >= request.getMigrationId) {
            existing
          } else {
            if (existing != null) existing.cancelled = true
            new CopyTask(shuffleKey, request.getMigrationId, file, target)
          })
      if (task.submitted.compareAndSet(false, true)) task.submit()
      task.toPb
    }.toSeq
    context.reply(response(StatusCode.SUCCESS, tasks))
  }

  def handleGetStatus(context: RpcCallContext, request: PbGetMigrationStatus): Unit = {
    val statuses = request.getUniqueIdsList.asScala.map { uniqueId =>
      Option(copies.get(key(request.getShuffleKey, uniqueId))).map(_.toPb)
        .getOrElse(unknown(uniqueId))
    }.toSeq
    context.reply(response(StatusCode.SUCCESS, statuses))
  }

  def handleCancel(context: RpcCallContext, request: PbCancelMigration): Unit = {
    val shuffleKey = request.getShuffleKey
    val uniqueIds =
      if (request.getUniqueIdsCount > 0) request.getUniqueIdsList.asScala
      else copies.values().asScala.filter(_.shuffleKey == shuffleKey).map(_.uniqueId).toSeq
    val statuses = uniqueIds.toSeq.map { uniqueId =>
      val removed = new AtomicReference[CopyTask]()
      copies.computeIfPresent(
        key(shuffleKey, uniqueId),
        (_, task) =>
          if (request.getMigrationId == 0 || task.migrationId == request.getMigrationId) {
            task.cancelled = true
            removed.set(task)
            null
          } else {
            task
          })
      Option(removed.get()).map(_.toPb).getOrElse(unknown(uniqueId))
    }
    context.reply(response(StatusCode.SUCCESS, statuses))
  }

  /**
   * Runs a reserve that carries a migration id. Refuses unique ids this worker already holds as
   * a slot or a file, so one worker never ends up with two copies of a partition, then tags the
   * new slots with the migration id.
   */
  def reserveTagged(
      context: RpcCallContext,
      shuffleKey: String,
      migrationId: Long,
      locations: Seq[PartitionLocation])(reserve: => Boolean): Unit = reserveLock.synchronized {
    val held = locations.map(_.getUniqueId).filter(holds(shuffleKey, _))
    val destroyed =
      locations.count(l => destroyedEarly.remove(key(shuffleKey, l.getUniqueId, migrationId))) > 0
    if (destroyed || held.nonEmpty) {
      val msg =
        if (destroyed) s"Migration $migrationId of $shuffleKey was already destroyed"
        else s"Already holds ${held.mkString(",")} of $shuffleKey"
      logWarning(s"Refuse migration $migrationId reserve. $msg.")
      context.reply(ReserveSlotsResponse(StatusCode.RESERVE_SLOTS_FAILED, msg))
    } else if (reserve) {
      locations.foreach(loc => tags.put(key(shuffleKey, loc.getUniqueId), migrationId))
    }
  }

  /** Of the given unique ids, the ones reserved by this migration id. Untags them. */
  def untag(shuffleKey: String, migrationId: Long, uniqueIds: JList[String]): JList[String] =
    reserveLock.synchronized {
      uniqueIds.asScala.filter { uniqueId =>
        val tagged = tags.remove(key(shuffleKey, uniqueId), migrationId)
        if (!tagged) destroyedEarly.add(key(shuffleKey, uniqueId, migrationId))
        tagged
      }.asJava
    }

  def isTagged(shuffleKey: String, uniqueId: String): Boolean =
    tags.containsKey(key(shuffleKey, uniqueId))

  /**
   * After `commit`, sets the CRC32 of the committed copy it left in `toChecksum`, if any. A copy
   * that can't be read keeps checksum -1, which the LifecycleManager refuses.
   */
  def checksumAfter(
      commit: CompletableFuture[Void],
      toChecksum: AtomicReference[(StorageInfo, String)]): CompletableFuture[Void] =
    commit.thenRunAsync(
      new Runnable {
        override def run(): Unit = Option(toChecksum.get()).foreach { case (info, path) =>
          try {
            info.setChecksum(checksum(path))
          } catch {
            case e: IOException => logWarning(s"Failed to checksum $path.", e)
          }
        }
      },
      checksumPool)

  private def checksum(path: String): Long = {
    val crc = new CRC32()
    val buf = ByteBuffer.allocate(64 * 1024)
    val channel = FileChannel.open(Paths.get(path), StandardOpenOption.READ)
    try {
      while (channel.read(buf) > 0) {
        buf.flip()
        crc.update(buf)
        buf.clear()
      }
    } finally {
      channel.close()
    }
    crc.getValue
  }

  def cleanup(expiredShuffleKeys: JSet[String]): Unit = {
    releasedShuffleKeys.removeAll(expiredShuffleKeys)
    copies.entrySet().removeIf { entry =>
      val expired = expiredShuffleKeys.contains(entry.getValue.shuffleKey)
      if (expired) entry.getValue.cancelled = true
      expired
    }
    expiredShuffleKeys.asScala.foreach { shuffleKey =>
      tags.keySet().removeIf(_.startsWith(s"$shuffleKey-"))
      destroyedEarly.removeIf(_.startsWith(s"$shuffleKey-"))
    }
  }

  def stop(): Unit = {
    copies.values().asScala.foreach(_.cancelled = true)
    pools.values().asScala.foreach(_.shutdownNow())
    checksumPool.shutdownNow()
  }

  // For tests.
  private[worker] def copiesOf(shuffleKey: String): Int =
    copies.values().asScala.count(_.shuffleKey == shuffleKey)
  private[worker] def tagged(shuffleKey: String): Int =
    tags.keySet().asScala.count(_.startsWith(s"$shuffleKey-"))

  private def holds(shuffleKey: String, uniqueId: String): Boolean = {
    worker.partitionLocationInfo.getPrimaryLocation(shuffleKey, uniqueId) != null ||
    worker.partitionLocationInfo.getReplicaLocation(shuffleKey, uniqueId) != null ||
    Seq(PartitionLocation.Mode.PRIMARY, PartitionLocation.Mode.REPLICA).exists { mode =>
      worker.storageManager.getFileInfo(
        shuffleKey,
        PartitionLocation.getFileName(uniqueId, mode)) != null
    }
  }

  private def unknown(uniqueId: String): PbMigrationStatus =
    PbMigrationStatus.newBuilder().setUniqueId(uniqueId)
      .setState(PbMigrationStatus.State.UNKNOWN).build()

  private def response(
      status: StatusCode,
      statuses: Seq[PbMigrationStatus]): PbMigrationStatusResponse =
    PbMigrationStatusResponse.newBuilder()
      .setStatus(status.getValue)
      .addAllFiles(statuses.asJava)
      .build()

  private class CopyTask(
      val shuffleKey: String,
      val migrationId: Long,
      request: PbMigrationFile,
      target: PartitionLocation) extends Runnable {
    val uniqueId: String = target.getUniqueId
    val submitted = new AtomicBoolean(false)
    @volatile var cancelled = false
    @volatile var state: PbMigrationStatus.State = PbMigrationStatus.State.PENDING
    @volatile var error = ""
    @volatile var checksum = 0L
    private val ackedBytes = new AtomicLong(0L)
    private val pushFailure = new AtomicReference[String]()
    private var file: DiskFileInfo = _
    // Read per copy, so a test can set them on one running worker.
    private val pushDelayMs = conf.testWorkerDecommissionMigrationPushDelay
    private val corruptPush = conf.testWorkerDecommissionMigrationCorruptPush

    def toPb: PbMigrationStatus = PbMigrationStatus.newBuilder()
      .setUniqueId(uniqueId)
      .setMigrationId(migrationId)
      .setState(state)
      .setBytes(ackedBytes.get())
      .setError(error)
      .setChecksum(checksum)
      .build()

    def submit(): Unit =
      try {
        worker.storageManager.getFileInfo(shuffleKey, request.getFileName) match {
          case disk: DiskFileInfo if !disk.isDFS && disk.isReduceFileMeta =>
            file = disk
            pools.computeIfAbsent(
              DeviceInfo.getMountPoint(disk.getFilePath, worker.storageManager.mountPoints),
              _ =>
                ThreadUtils.newDaemonFixedThreadPool(
                  filesPerDisk,
                  s"worker-decommission-copy-${pools.size()}")).execute(this)
          case other =>
            fail(s"No local reduce file ${request.getFileName}, found $other")
        }
      } catch {
        case NonFatal(e) => fail(s"${e.getClass.getSimpleName}: ${e.getMessage}")
      }

    private def fail(msg: String): Unit = {
      error = msg
      state = PbMigrationStatus.State.FAILED
      logWarning(s"Failed to copy $shuffleKey $uniqueId to ${target.hostAndPorts()}: $msg")
    }

    override def run(): Unit = {
      if (cancelled) return
      state = PbMigrationStatus.State.RUNNING
      val start = System.currentTimeMillis()
      val pin = pinStreamIds.getAndDecrement()
      // The sorter deletes the original once sorted and nobody reads it. The sorted file has a
      // different layout, so skip the copy if only that one is left.
      if (!file.addStream(pin)) {
        fail("only a sorted copy is left")
        return
      }
      try {
        val offsets = file.getReduceFileMeta.getChunkOffsets.asScala.map(_.longValue()).toList
        val expected = request.getChunkOffsetsList.asScala.map(_.longValue()).toList
        if (file.getFileLength != request.getFileSize || offsets != expected) {
          throw new IOException(s"layout differs from the request, file has " +
            s"${file.getFileLength} bytes and offsets ${offsets.mkString(",")}")
        }
        push(offsets)
        state = PbMigrationStatus.State.DONE
        logInfo(s"Copied $shuffleKey $uniqueId (${ackedBytes.get()} bytes, " +
          s"${offsets.size - 1} chunks) to ${target.hostAndPorts()} in " +
          s"${System.currentTimeMillis() - start}ms.")
      } catch {
        case NonFatal(e) => fail(s"${e.getClass.getSimpleName}: ${e.getMessage}")
        case e: InterruptedException => fail(s"interrupted: $e")
      } finally {
        file.closeStream(pin)
      }
    }

    // Pushes on one connection, in chunk order. The destination writes a connection's pushes
    // in order and flushes before a push that doesn't fit its buffer, so each push closes one
    // chunk there.
    private def push(offsets: List[Long]): Unit = {
      val client =
        worker.replicateClientFactory.createClient(target.getHost, target.getReplicatePort)
      val permits = new Semaphore(pushesPerFile)
      val waitMs = pushTimeoutMs * 2
      val crc = new CRC32()
      val channel = FileChannel.open(Paths.get(file.getFilePath), StandardOpenOption.READ)
      try {
        offsets.sliding(2).zipWithIndex.foreach {
          case (List(from, to), index) =>
            if (cancelled) throw new IOException("cancelled")
            Option(pushFailure.get()).foreach(msg => throw new IOException(msg))
            if (pushDelayMs > 0) Thread.sleep(pushDelayMs)
            val body = new Array[Byte]((to - from).toInt)
            channel.position(from)
            JavaUtils.readFully(channel, ByteBuffer.wrap(body))
            crc.update(body)
            if (corruptPush && index == 0)
              body(body.length - 1) = (body(body.length - 1) ^ 1).toByte
            acquire(permits, 1, waitMs)
            client.pushData(
              new PushData(
                PartitionLocation.Mode.REPLICA.mode(),
                shuffleKey,
                uniqueId,
                new NettyManagedBuffer(Unpooled.wrappedBuffer(body))),
              pushTimeoutMs,
              new Callback(body.length, permits))
          case _ =>
        }
        acquire(permits, pushesPerFile, waitMs)
        Option(pushFailure.get()).foreach(msg => throw new IOException(msg))
        if (ackedBytes.get() != request.getFileSize) {
          throw new IOException(
            s"pushed ${ackedBytes.get()} bytes, expected ${request.getFileSize}")
        }
        checksum = crc.getValue
      } finally {
        channel.close()
      }
    }

    // Waits in short slices, so a cancelled copy gives its thread back soon.
    private def acquire(permits: Semaphore, n: Int, waitMs: Long): Unit = {
      val deadline = System.currentTimeMillis() + waitMs
      while (!permits.tryAcquire(n, 100, TimeUnit.MILLISECONDS)) {
        if (cancelled) throw new IOException("cancelled")
        if (System.currentTimeMillis() >= deadline) {
          throw new IOException(s"no push reply in ${waitMs}ms")
        }
      }
    }

    private class Callback(bytes: Int, permits: Semaphore) extends RpcResponseCallback {
      override def onSuccess(reply: ByteBuffer): Unit = {
        try {
          // An empty reply is SUCCESS. HARD_SPLIT means the destination didn't write it.
          val status = if (reply.remaining() > 0) StatusCode.fromValue(reply.get()) else null
          status match {
            case null | StatusCode.SUCCESS | StatusCode.SOFT_SPLIT |
                StatusCode.PUSH_DATA_SUCCESS_PRIMARY_CONGESTED |
                StatusCode.PUSH_DATA_SUCCESS_REPLICA_CONGESTED =>
              ackedBytes.addAndGet(bytes)
            case other => pushFailure.compareAndSet(null, s"push returned $other")
          }
        } finally {
          permits.release()
        }
      }

      override def onFailure(e: Throwable): Unit = {
        pushFailure.compareAndSet(null, s"push failed: $e")
        permits.release()
      }
    }
  }
}
