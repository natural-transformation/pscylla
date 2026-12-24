/*
 * Copyright 2026 Natural Transformation BV
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.naturaltransformation.pekko.scylladb.cleanup

import com.naturaltransformation.pekko.scylladb.snapshot.SnapshotRows
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, StoredRows, TestEntity}

import org.apache.pekko.persistence.SnapshotMetadata

/** Deleting snapshots with the cleanup tool, and the events before them. */
class CleanupSnapshotsSpec extends ScyllaSpec with StoredRows with SnapshotRows {

  private lazy val cleanup = newCleanup()

  /** An entity without events, and with a snapshot for each of the given times. Sequence numbers start at 1. */
  private def newSnapshots(times: Long*): String = {
    val pid = newPid()
    times.zipWithIndex.foreach { case (time, index) => writeSnapshot(pid, index + 1L, time) }
    pid
  }

  /** 9 events, and snapshots after 3 and 6 of them. */
  private def newEntity(): String = {
    val pid = newPid()
    withEntity(pid) { entity =>
      persist(entity, tagged(1, 3): _*)
      takeSnapshot(entity)
      persist(entity, tagged(4, 6): _*)
      takeSnapshot(entity)
      persist(entity, tagged(7, 9): _*)
    }
    pid
  }

  private def remaining(pid: String): Set[Long] = snapshotsOf(pid).keySet

  "deleteAllSnapshots" must {

    "delete the snapshots, and no events" in {
      val pid = newEntity()
      cleanup.deleteAllSnapshots(pid).futureValue
      snapshotsOf(pid) shouldBe empty
      recover(pid) shouldBe TestEntity.State(tagged(1, 9).toList, replayed = 9, lastSequenceNr = 9)
    }

    "delete those of all persistence ids in a list, and of no others" in {
      val pids  = List.fill(5)(newSnapshots(100, 200))
      val other = newSnapshots(100, 200)
      cleanup.deleteAllSnapshots(pids).futureValue
      pids.foreach(pid => snapshotsOf(pid) shouldBe empty)
      remaining(other) shouldBe Set(1, 2)
    }
  }

  "deleteBeforeSnapshot with a number of snapshots to keep" must {

    "keep the last ones, and return the oldest of them" in {
      val pid = newSnapshots(1000, 2000, 3000)
      cleanup.deleteBeforeSnapshot(pid, 2).futureValue shouldBe Some(SnapshotMetadata(pid, 2, 2000))
      remaining(pid) shouldBe Set(2, 3)
    }

    "keep all when there are not so many" in {
      val pid = newSnapshots(1000, 2000, 3000)
      cleanup.deleteBeforeSnapshot(pid, 3).futureValue shouldBe Some(SnapshotMetadata(pid, 1, 1000))
      cleanup.deleteBeforeSnapshot(pid, 4).futureValue shouldBe Some(SnapshotMetadata(pid, 1, 1000))
      remaining(pid) shouldBe Set(1, 2, 3)
    }

    "return nothing when there are no snapshots" in {
      cleanup.deleteBeforeSnapshot(newPid(), 2).futureValue shouldBe None
      cleanup.deleteBeforeSnapshot(newPid(), 2, 100).futureValue shouldBe None
    }

    "refuse to delete all" in {
      an[IllegalArgumentException] should be thrownBy cleanup.deleteBeforeSnapshot(newPid(), 0)
      an[IllegalArgumentException] should be thrownBy cleanup.deleteBeforeSnapshot(newPid(), 0, 100)
      an[IllegalArgumentException] should be thrownBy cleanup.deleteBeforeSnapshot(newPid(), 1, -1)
    }
  }

  "deleteBeforeSnapshot with a number of snapshots and a time" must {

    "also keep snapshots after that time" in {
      val pid = newSnapshots(1000, 2000, 3000, 4000)
      cleanup.deleteBeforeSnapshot(pid, 2, 1500).futureValue shouldBe Some(SnapshotMetadata(pid, 2, 2000))
      remaining(pid) shouldBe Set(2, 3, 4)
    }

    "keep a snapshot after that time, even if an older one comes later" in {
      // The clocks of two nodes are never the same.
      val pid = newSnapshots(1000, 3000, 2000, 4000)
      cleanup.deleteBeforeSnapshot(pid, 1, 2500).futureValue shouldBe Some(SnapshotMetadata(pid, 2, 3000))
      remaining(pid) shouldBe Set(2, 3, 4)
    }

    "treat the time as exclusive" in {
      val pid = newSnapshots(1000, 2000, 3000, 4000)
      cleanup.deleteBeforeSnapshot(pid, 1, 2000).futureValue shouldBe Some(SnapshotMetadata(pid, 3, 3000))
      remaining(pid) shouldBe Set(3, 4)
    }

    "keep the number of snapshots, even if they are too old" in {
      val pid = newSnapshots(1000, 2000, 3000, 4000)
      cleanup.deleteBeforeSnapshot(pid, 2, 5000).futureValue shouldBe Some(SnapshotMetadata(pid, 3, 3000))
      remaining(pid) shouldBe Set(3, 4)
    }

    "keep all when none is old enough" in {
      val pid = newSnapshots(1000, 2000, 3000)
      cleanup.deleteBeforeSnapshot(pid, 1, 500).futureValue shouldBe Some(SnapshotMetadata(pid, 1, 1000))
      remaining(pid) shouldBe Set(1, 2, 3)
    }
  }

  "cleanupBeforeSnapshot" must {

    "delete the older snapshots, and the events that the oldest remaining one contains" in {
      val pid = newEntity()
      cleanup.cleanupBeforeSnapshot(pid, 1).futureValue
      remaining(pid) shouldBe Set(6)
      storedSequenceNrs(pid) shouldBe (7 to 9)
      recover(pid) shouldBe TestEntity.State(tagged(1, 9).toList, replayed = 3, lastSequenceNr = 9)
    }

    "keep the events that are needed to recover from the oldest remaining snapshot" in {
      val pid = newEntity()
      cleanup.cleanupBeforeSnapshot(pid, 2).futureValue
      remaining(pid) shouldBe Set(3, 6)
      storedSequenceNrs(pid) shouldBe (4 to 9)
    }

    "keep more when snapshots are not older than the given time" in {
      val pid = newEntity()
      cleanup.cleanupBeforeSnapshot(pid, 1, keepAfter = 100).futureValue
      remaining(pid) shouldBe Set(3, 6)
      storedSequenceNrs(pid) shouldBe (4 to 9)

      cleanup.cleanupBeforeSnapshot(pid, 1, keepAfter = System.currentTimeMillis()).futureValue
      remaining(pid) shouldBe Set(6)
      storedSequenceNrs(pid) shouldBe (7 to 9)
    }

    "delete nothing when there is no snapshot" in {
      val pid = newPid()
      withEntity(pid)(persist(_, "a", "b"))
      cleanup.cleanupBeforeSnapshot(pid, 1).futureValue
      cleanup.cleanupBeforeSnapshot(pid, 1, keepAfter = 100).futureValue
      storedSequenceNrs(pid) shouldBe List(1, 2)
      deletedTo(pid) shouldBe None
    }

    "do that for all persistence ids in a list" in {
      val withoutTime = List.fill(3)(newEntity())
      cleanup.cleanupBeforeSnapshot(withoutTime, 1).futureValue
      val withTime = List.fill(3)(newEntity())
      cleanup.cleanupBeforeSnapshot(withTime, 1, keepAfter = System.currentTimeMillis()).futureValue

      (withoutTime ::: withTime).foreach { pid =>
        remaining(pid) shouldBe Set(6)
        storedSequenceNrs(pid) shouldBe (7 to 9)
      }
    }
  }
}
