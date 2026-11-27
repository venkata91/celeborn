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

import java.io.{ByteArrayOutputStream, IOException}
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.{Paths, StandardOpenOption}
import java.util.{Set => JSet}
import java.util.concurrent.{ConcurrentHashMap, ExecutorService, TimeUnit}
import java.util.concurrent.atomic.AtomicLong

import scala.collection.JavaConverters._
import scala.concurrent.{Await, Promise}
import scala.concurrent.duration.Duration
import scala.util.control.NonFatal

import io.netty.buffer.Unpooled

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.meta.DiskFileInfo
import org.apache.celeborn.common.network.buffer.NettyManagedBuffer
import org.apache.celeborn.common.network.client.RpcResponseCallback
import org.apache.celeborn.common.network.protocol.PushData
import org.apache.celeborn.common.protocol.{PartitionLocation, PbMigratePartitions, PbMigratePartitionsResponse}
import org.apache.celeborn.common.protocol.PbWorkerStatus.State
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.rpc.RpcCallContext
import org.apache.celeborn.common.unsafe.Platform
import org.apache.celeborn.common.util.{JavaUtils, PbSerDeUtils, ThreadUtils}

/**
 * Copies committed shuffle files off a decommissioning worker when the LifecycleManager asks.
 * Each file goes to a replica slot the LifecycleManager reserved on the target worker, through
 * the normal replicate push path, so the target writes it like any replica.
 */
private[worker] class PartitionMigrator(conf: CelebornConf, worker: Worker) extends Logging {
  private val enabled = conf.workerDecommissionMigrationEnabled
  private val pushBufferSize = conf.workerDecommissionMigrationPushBufferSize
  private val pushTimeoutMs = conf.pushDataTimeoutMs
  // Fetch stream ids are never negative, so pins can't clash with them.
  private val pinStreamIds = new AtomicLong(-1L)

  // Shuffles whose locations all moved elsewhere. Decommission stops waiting for them.
  val releasedShuffleKeys: JSet[String] = ConcurrentHashMap.newKeySet[String]()

  private val pool: ExecutorService =
    ThreadUtils.newDaemonSingleThreadExecutor("worker-partition-migrator")

  def handle(context: RpcCallContext, request: PbMigratePartitions): Unit = {
    val state = worker.workerStatusManager.getWorkerState()
    if (!enabled || state != State.InDecommission) {
      logInfo(s"Reject migration of ${request.getShuffleKey}, enabled $enabled, state $state.")
      context.reply(response(StatusCode.REQUEST_FAILED, Nil, Nil))
      return
    }
    if (request.getReleaseShuffle) {
      releasedShuffleKeys.add(request.getShuffleKey)
      logInfo(s"Released ${request.getShuffleKey} for decommission, its locations moved.")
      context.reply(response(StatusCode.SUCCESS, Nil, Nil))
      return
    }
    // Copying can take a while, so keep it off the RPC thread.
    pool.submit(new Runnable {
      override def run(): Unit = {
        val (migrated, failed) = request.getTargetsMap.asScala.toSeq.partition {
          case (fileName, target) =>
            migrate(request.getShuffleKey, fileName, PbSerDeUtils.fromPbPartitionLocation(target))
        }
        context.reply(response(StatusCode.SUCCESS, migrated.map(_._1), failed.map(_._1)))
      }
    })
  }

  def stop(): Unit = {
    pool.shutdownNow()
  }

  private def response(
      status: StatusCode,
      migrated: Seq[String],
      failed: Seq[String]): PbMigratePartitionsResponse = {
    PbMigratePartitionsResponse.newBuilder()
      .setStatus(status.getValue)
      .addAllMigratedFileNames(migrated.asJava)
      .addAllFailedFileNames(failed.asJava)
      .build()
  }

  private def migrate(shuffleKey: String, fileName: String, target: PartitionLocation): Boolean = {
    val start = System.currentTimeMillis()
    try {
      worker.storageManager.getFileInfo(shuffleKey, fileName) match {
        case file: DiskFileInfo if !file.isDFS && file.isReduceFileMeta =>
          val streamId = pinStreamIds.getAndDecrement()
          // Pin the file so the sorter keeps it. Once sorted, the original may be gone, and the
          // sorted file holds the same batches in map order, so copy that one instead.
          val path = if (file.addStream(streamId)) file.getFilePath else file.getSortedPath
          val bytes =
            try {
              pushFile(shuffleKey, path, target)
            } finally {
              file.closeStream(streamId)
            }
          logInfo(s"Migrated $shuffleKey $fileName ($bytes bytes) to " +
            s"${target.hostAndPorts()} in ${System.currentTimeMillis() - start}ms.")
          true
        case null =>
          logWarning(s"Skip migration of $shuffleKey $fileName, file not found.")
          false
        case other =>
          logWarning(s"Skip migration of $shuffleKey $fileName, unsupported file $other.")
          false
      }
    } catch {
      case NonFatal(e) =>
        logWarning(s"Failed to migrate $shuffleKey $fileName to ${target.hostAndPorts()}.", e)
        false
    }
  }

  // Pushes whole batches only, so chunk offsets on the target stay on batch boundaries.
  private def pushFile(shuffleKey: String, path: String, target: PartitionLocation): Long = {
    val client =
      worker.replicateClientFactory.createClient(target.getHost, target.getReplicatePort)
    val channel = FileChannel.open(Paths.get(path), StandardOpenOption.READ)
    val pending = new ByteArrayOutputStream()
    val header = new Array[Byte](16)
    var total = 0L

    def flush(): Unit = {
      if (pending.size() > 0) {
        val body = pending.toByteArray
        pending.reset()
        val pushData = new PushData(
          PartitionLocation.Mode.REPLICA.mode(),
          shuffleKey,
          target.getUniqueId,
          new NettyManagedBuffer(Unpooled.wrappedBuffer(body)))
        val promise = Promise[ByteBuffer]()
        client.pushData(
          pushData,
          pushTimeoutMs,
          new RpcResponseCallback {
            override def onSuccess(response: ByteBuffer): Unit = promise.trySuccess(response)
            override def onFailure(e: Throwable): Unit = promise.tryFailure(e)
          })
        val reply = Await.result(promise.future, Duration(pushTimeoutMs * 2, TimeUnit.MILLISECONDS))
        if (reply.remaining() > 0) {
          StatusCode.fromValue(reply.get()) match {
            case StatusCode.SUCCESS | StatusCode.SOFT_SPLIT |
                StatusCode.PUSH_DATA_SUCCESS_PRIMARY_CONGESTED |
                StatusCode.PUSH_DATA_SUCCESS_REPLICA_CONGESTED =>
            case status => throw new IOException(s"Push to target returned $status")
          }
        }
        total += body.length
      }
    }

    try {
      while (channel.position() < channel.size()) {
        JavaUtils.readFully(channel, ByteBuffer.wrap(header))
        val size = Platform.getInt(header, Platform.BYTE_ARRAY_OFFSET + 12)
        if (size < 0) {
          throw new IOException(s"Bad batch size $size in $path at ${channel.position() - 16}")
        }
        if (pending.size() > 0 && pending.size() + header.length + size > pushBufferSize) {
          flush()
        }
        val batch = new Array[Byte](size)
        JavaUtils.readFully(channel, ByteBuffer.wrap(batch))
        pending.write(header)
        pending.write(batch)
      }
      flush()
      total
    } finally {
      channel.close()
    }
  }
}
