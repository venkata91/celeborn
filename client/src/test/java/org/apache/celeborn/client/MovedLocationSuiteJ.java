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

package org.apache.celeborn.client;

import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;

import org.junit.Test;

import org.apache.celeborn.common.protocol.PartitionLocation;
import org.apache.celeborn.common.protocol.StorageInfo;

public class MovedLocationSuiteJ {
  private static final int PARTITION = 3;
  // The two copies of one partition can have different chunk boundaries.
  private static final List<Long> PRIMARY_CHUNKS = Arrays.asList(0L, 4096L, 8192L, 9000L);
  private static final List<Long> REPLICA_CHUNKS = Arrays.asList(0L, 5000L, 9000L);

  private static PartitionLocation location(
      String host, PartitionLocation.Mode mode, List<Long> chunks) {
    PartitionLocation loc = new PartitionLocation(PARTITION, 0, host, 1, 2, 3, 4, mode);
    loc.setStorageInfo(new StorageInfo(StorageInfo.Type.HDD, "/mnt", true, "f", 0, 9000L, chunks));
    return loc;
  }

  private static PartitionLocation pair(PartitionLocation entry, PartitionLocation peer) {
    entry.setPeer(peer);
    peer.setPeer(entry);
    return entry;
  }

  private static ShuffleClientImpl.ReduceFileGroups groups(PartitionLocation entry) {
    ShuffleClientImpl.ReduceFileGroups groups = new ShuffleClientImpl.ReduceFileGroups();
    groups.partitionGroups = new HashMap<>();
    groups.partitionGroups.put(PARTITION, new HashSet<>(Collections.singleton(entry)));
    return groups;
  }

  private static PartitionLocation find(
      ShuffleClientImpl.ReduceFileGroups groups, PartitionLocation failed, boolean byChunkIndex) {
    return ShuffleClientImpl.findMovedLocation(groups, PARTITION, failed, byChunkIndex);
  }

  // The reader's view: entry P on S, peer R on W2. Then W2 decommissions and R moves to D.
  @Test
  public void chunkRangeReadIgnoresMovedPeer() {
    PartitionLocation stale =
        pair(
            location("s", PartitionLocation.Mode.PRIMARY, PRIMARY_CHUNKS),
            location("w2", PartitionLocation.Mode.REPLICA, REPLICA_CHUNKS));
    PartitionLocation movedPeer = location("d", PartitionLocation.Mode.REPLICA, REPLICA_CHUNKS);
    ShuffleClientImpl.ReduceFileGroups current =
        groups(pair(location("s", PartitionLocation.Mode.PRIMARY, PRIMARY_CHUNKS), movedPeer));

    // P's chunk range means nothing on R's copy.
    assertNull(find(current, stale, true));
    // A whole-file read can take any copy.
    assertSame(movedPeer, find(current, stale, false));
  }

  @Test
  public void chunkRangeReadFollowsMovedEntry() {
    PartitionLocation stale =
        pair(
            location("s", PartitionLocation.Mode.PRIMARY, PRIMARY_CHUNKS),
            location("w2", PartitionLocation.Mode.REPLICA, REPLICA_CHUNKS));
    PartitionLocation movedEntry = location("d", PartitionLocation.Mode.REPLICA, PRIMARY_CHUNKS);
    ShuffleClientImpl.ReduceFileGroups current =
        groups(pair(movedEntry, location("w2", PartitionLocation.Mode.REPLICA, REPLICA_CHUNKS)));
    assertSame(movedEntry, find(current, stale, true));
  }

  @Test
  public void chunkRangeReadTakesEntryWhenBothMoved() {
    PartitionLocation stale =
        pair(
            location("s", PartitionLocation.Mode.PRIMARY, PRIMARY_CHUNKS),
            location("w2", PartitionLocation.Mode.REPLICA, REPLICA_CHUNKS));
    PartitionLocation movedEntry = location("d1", PartitionLocation.Mode.REPLICA, PRIMARY_CHUNKS);
    ShuffleClientImpl.ReduceFileGroups current =
        groups(pair(movedEntry, location("d2", PartitionLocation.Mode.REPLICA, REPLICA_CHUNKS)));
    assertSame(movedEntry, find(current, stale, true));
  }

  @Test
  public void chunkRangeReadRefusesOtherChunks() {
    PartitionLocation stale = location("s", PartitionLocation.Mode.PRIMARY, PRIMARY_CHUNKS);
    PartitionLocation other = location("d", PartitionLocation.Mode.REPLICA, REPLICA_CHUNKS);
    ShuffleClientImpl.ReduceFileGroups current = groups(other);
    assertNull(find(current, stale, true));
    assertSame(other, find(current, stale, false));
  }
}
