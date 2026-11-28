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
import java.util.{ArrayList => JArrayList, Set => JSet}
import java.util.concurrent.{ConcurrentHashMap, ExecutorService, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.JavaConverters._
import scala.concurrent.{Await, Promise}
import scala.concurrent.duration.Duration
import scala.util.control.NonFatal

import io.netty.buffer.Unpooled

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.meta.ReduceFileMeta
import org.apache.celeborn.common.network.TransportContext
import org.apache.celeborn.common.network.buffer.ManagedBuffer
import org.apache.celeborn.common.network.client.{ChunkReceivedCallback, TransportClient, TransportClientFactory}
import org.apache.celeborn.common.network.protocol.TransportMessage
import org.apache.celeborn.common.network.server.BaseMessageHandler
import org.apache.celeborn.common.network.util.TransportConf
import org.apache.celeborn.common.protocol._
import org.apache.celeborn.common.protocol.PbWorkerStatus.State
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.rpc.RpcCallContext
import org.apache.celeborn.common.unsafe.Platform
import org.apache.celeborn.common.util.{PbSerDeUtils, ThreadUtils, Utils}
import org.apache.celeborn.service.deploy.worker.storage.PartitionDataWriter

/**
 * Both ends of decommission migration.
 *
 * On a decommissioning worker it tracks the shuffles the LifecycleManager has released, so
 * decommission stops waiting for them and fetches for them get PARTITION_MOVED.
 *
 * On a destination worker it pulls committed files from the decommissioning worker's fetch
 * server into replica slots the LifecycleManager reserved, then keeps the source's chunk
 * boundaries when the LifecycleManager commits the slot, so the copy has the same chunk layout.
 */
private[worker] class PartitionMigrator(conf: CelebornConf, worker: Worker) extends Logging {
  private val enabled = conf.workerDecommissionMigrationEnabled
  private val fetchTimeoutMs = conf.clientFetchTimeoutMs
  private val chunkDelayMs = conf.testWorkerDecommissionMigrationImportChunkDelay

  val releasedShuffleKeys: JSet[String] = ConcurrentHashMap.newKeySet[String]()

  // Keyed by shuffle key and the target's unique id, which is also the source's.
  private val imports = new ConcurrentHashMap[String, ImportTask]()

  private val (pool, transportContext, clientFactory)
      : (ExecutorService, TransportContext, TransportClientFactory) =
    if (enabled) {
      val threads = conf.workerDecommissionMigrationImportThreads
      val transportConf: TransportConf =
        Utils.fromCelebornConf(conf, TransportModuleConstants.DATA_MODULE, threads)
      val context = new TransportContext(transportConf, new BaseMessageHandler(), false)
      (
        ThreadUtils.newDaemonFixedThreadPool(threads, "worker-decommission-import"),
        context,
        context.createClientFactory())
    } else {
      (null, null, null)
    }

  private def taskKey(shuffleKey: String, uniqueId: String): String = s"$shuffleKey-$uniqueId"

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

  def handleImport(context: RpcCallContext, request: PbImportPartitions): Unit = {
    if (!enabled) {
      context.reply(statusResponse(StatusCode.REQUEST_FAILED, Nil))
      return
    }
    val shuffleKey = request.getShuffleKey
    val tasks = request.getPartitionsList.asScala.map { partition =>
      val uniqueId = PbSerDeUtils.fromPbPartitionLocation(partition.getTarget).getUniqueId
      // A retry or late duplicate of a request we already have keeps the existing task.
      val task = imports.compute(
        taskKey(shuffleKey, uniqueId),
        (_, existing) =>
          if (existing != null && existing.migrationId >= request.getMigrationId) {
            existing
          } else {
            if (existing != null) existing.cancelled = true
            new ImportTask(shuffleKey, uniqueId, request, partition)
          })
      if (task.submitted.compareAndSet(false, true)) pool.execute(task)
      task
    }
    context.reply(statusResponse(StatusCode.SUCCESS, tasks))
  }

  def handleGetStatus(context: RpcCallContext, request: PbGetImportStatus): Unit = {
    val tasks = request.getUniqueIdsList.asScala.map { uniqueId =>
      Option(imports.get(taskKey(request.getShuffleKey, uniqueId))).getOrElse(unknown(uniqueId))
    }
    context.reply(statusResponse(StatusCode.SUCCESS, tasks))
  }

  def handleCancel(context: RpcCallContext, request: PbCancelImport): Unit = {
    val tasks = request.getUniqueIdsList.asScala.map { uniqueId =>
      val task = imports.remove(taskKey(request.getShuffleKey, uniqueId))
      if (task == null) {
        unknown(uniqueId)
      } else {
        task.cancelled = true
        task
      }
    }
    context.reply(statusResponse(StatusCode.SUCCESS, tasks))
  }

  /**
   * Called when a replica slot is committed. If the slot was filled by an import, gives the file
   * the source's chunk boundaries, or fails the commit if the import didn't finish.
   */
  def applyImportedLayout(
      shuffleKey: String,
      uniqueId: String,
      writer: PartitionDataWriter): Unit = {
    val task = imports.get(taskKey(shuffleKey, uniqueId))
    if (task == null) return
    val file = writer.getDiskFileInfo
    if (task.state != PbImportStatus.State.DONE) {
      throw new IOException(s"Import of $shuffleKey $uniqueId is ${task.state}, not done")
    } else if (file == null || file.isDFS) {
      throw new IOException(s"Import of $shuffleKey $uniqueId didn't land on local disk")
    } else if (file.getFileLength != task.offsets.get(task.offsets.size() - 1)) {
      throw new IOException(s"Import of $shuffleKey $uniqueId wrote ${file.getFileLength} " +
        s"bytes, expected ${task.offsets.get(task.offsets.size() - 1)}")
    }
    file.replaceFileMeta(new ReduceFileMeta(new JArrayList(task.offsets), conf.shuffleChunkSize))
    imports.remove(taskKey(shuffleKey, uniqueId), task)
  }

  def cleanup(expiredShuffleKeys: java.util.Set[String]): Unit = {
    releasedShuffleKeys.removeAll(expiredShuffleKeys)
    imports.entrySet().removeIf { entry =>
      val expired = expiredShuffleKeys.contains(entry.getValue.shuffleKey)
      if (expired) entry.getValue.cancelled = true
      expired
    }
  }

  def stop(): Unit = {
    if (pool != null) {
      pool.shutdownNow()
      clientFactory.close()
      transportContext.close()
    }
  }

  private def unknown(uniqueId: String): PbImportStatus =
    PbImportStatus.newBuilder().setUniqueId(uniqueId)
      .setState(PbImportStatus.State.UNKNOWN).build()

  private def statusResponse(
      status: StatusCode,
      entries: Seq[Any]): PbImportStatusResponse = {
    val builder = PbImportStatusResponse.newBuilder().setStatus(status.getValue)
    entries.foreach {
      case task: ImportTask => builder.addImports(task.toPb)
      case pb: PbImportStatus => builder.addImports(pb)
    }
    builder.build()
  }

  private class ImportTask(
      val shuffleKey: String,
      val uniqueId: String,
      request: PbImportPartitions,
      partition: PbImportPartition) extends Runnable {
    val migrationId: Long = request.getMigrationId
    val submitted = new AtomicBoolean(false)
    // Chunk boundaries as received, starting at 0.
    val offsets = new JArrayList[java.lang.Long]()
    @volatile var cancelled = false
    @volatile var state: PbImportStatus.State = PbImportStatus.State.RUNNING
    @volatile var bytes = 0L
    @volatile var error = ""

    def toPb: PbImportStatus = PbImportStatus.newBuilder()
      .setUniqueId(uniqueId)
      .setMigrationId(migrationId)
      .setState(state)
      .setBytes(bytes)
      .setError(error)
      .build()

    override def run(): Unit = {
      val start = System.currentTimeMillis()
      val source = s"${request.getSourceHost}:${request.getSourceFetchPort}"
      try {
        val writer = worker.partitionLocationInfo.getReplicaLocation(shuffleKey, uniqueId) match {
          case working: WorkingPartition => working.getFileWriter
          case _ => throw new IOException("no reserved replica slot")
        }
        pull(writer)
        state = PbImportStatus.State.DONE
        logInfo(s"Imported $shuffleKey $uniqueId ($bytes bytes, ${offsets.size() - 1} chunks) " +
          s"from $source in ${System.currentTimeMillis() - start}ms.")
      } catch {
        case NonFatal(e) =>
          error = s"${e.getClass.getSimpleName}: ${e.getMessage}"
          state = PbImportStatus.State.FAILED
          logWarning(s"Failed to import $shuffleKey $uniqueId from $source.", e)
      }
    }

    private def pull(writer: PartitionDataWriter): Unit = {
      val expected = partition.getChunkOffsetsList
      if (expected.isEmpty) throw new IOException("no chunk offsets to match")
      val client = clientFactory.createClient(request.getSourceHost, request.getSourceFetchPort)
      val open = new TransportMessage(
        MessageType.OPEN_STREAM,
        PbOpenStream.newBuilder()
          .setShuffleKey(shuffleKey)
          .setFileName(partition.getSourceFileName)
          .setStartIndex(0)
          .setEndIndex(Integer.MAX_VALUE)
          .build()
          .toByteArray)
      val handler = TransportMessage.fromByteBuffer(
        client.sendRpcSync(open.toByteBuffer, fetchTimeoutMs)).getParsedPayload[PbStreamHandler]
      try {
        // A sorted source serves a different layout, which the reader's chunk ranges can't use.
        if (handler.getNumChunks != expected.size() - 1) {
          throw new IOException(s"source has ${handler.getNumChunks} chunks, " +
            s"expected ${expected.size() - 1}")
        }
        offsets.add(0L)
        (0 until handler.getNumChunks).foreach { chunkIndex =>
          if (cancelled) throw new IOException("cancelled")
          val chunk = fetch(client, handler.getStreamId, chunkIndex)
          val expectedSize = expected.get(chunkIndex + 1) - expected.get(chunkIndex)
          if (chunk.length != expectedSize) {
            throw new IOException(s"chunk $chunkIndex has ${chunk.length} bytes, " +
              s"expected $expectedSize")
          }
          writeBatches(writer, chunk)
          bytes += chunk.length
          offsets.add(bytes)
          if (chunkDelayMs > 0) Thread.sleep(chunkDelayMs)
        }
        if (bytes != partition.getFileSize) {
          throw new IOException(s"pulled $bytes bytes, expected ${partition.getFileSize}")
        }
      } finally {
        val end = new TransportMessage(
          MessageType.BUFFER_STREAM_END,
          PbBufferStreamEnd.newBuilder()
            .setStreamType(StreamType.ChunkStream)
            .setStreamId(handler.getStreamId)
            .build()
            .toByteArray)
        client.sendRpc(end.toByteBuffer)
      }
    }

    private def fetch(client: TransportClient, streamId: Long, chunkIndex: Int): Array[Byte] = {
      val promise = Promise[Array[Byte]]()
      client.fetchChunk(
        streamId,
        chunkIndex,
        fetchTimeoutMs,
        new ChunkReceivedCallback {
          override def onSuccess(index: Int, buffer: ManagedBuffer): Unit = {
            // The buffer is released when this returns.
            val nio = buffer.nioByteBuffer()
            val bytes = new Array[Byte](nio.remaining())
            nio.get(bytes)
            promise.trySuccess(bytes)
          }
          override def onFailure(index: Int, e: Throwable): Unit = promise.tryFailure(e)
        })
      Await.result(promise.future, Duration(fetchTimeoutMs * 2, TimeUnit.MILLISECONDS))
    }

    // One write per batch, like the push path, so the destination's map id bitmap is complete.
    private def writeBatches(writer: PartitionDataWriter, chunk: Array[Byte]): Unit = {
      var pos = 0
      while (pos < chunk.length) {
        if (chunk.length - pos < 16) throw new IOException(s"partial batch header at $pos")
        val size = Platform.getInt(chunk, Platform.BYTE_ARRAY_OFFSET + pos + 12)
        if (size < 0 || pos + 16 + size > chunk.length) {
          throw new IOException(s"batch of $size bytes at $pos crosses the chunk end")
        }
        val buf = Unpooled.wrappedBuffer(chunk, pos, 16 + size)
        writer.incrementPendingWrites()
        try {
          writer.write(buf)
        } catch {
          case e: Throwable =>
            writer.decrementPendingWrites()
            throw e
        } finally {
          buf.release()
        }
        pos += 16 + size
      }
    }
  }
}
