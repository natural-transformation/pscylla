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

package com.naturaltransformation.pekko.scylladb.snapshot

import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TestEntity}

import org.apache.pekko.persistence.{DeleteSnapshotsSuccess, Recovery, SnapshotSelectionCriteria}

import org.scalacheck.Gen
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

/** Which snapshots are loaded and deleted for given criteria. */
class SnapshotSelectionSpec extends ScyllaSpec with SnapshotRows with ScalaCheckPropertyChecks {

  /**
   * Sequence number and time. They are not in the same order, because the clocks of two nodes are never the same. So
   * the time of a snapshot says nothing about the ones before it.
   */
  private val snapshots = Map(10L -> 500L, 20L -> 100L, 30L -> 300L, 40L -> 200L, 50L -> 600L, 60L -> 400L)

  /** All bounds are inclusive. */
  private def matching(criteria: SnapshotSelectionCriteria): Map[Long, Long] =
    snapshots.filter { case (sequenceNr, timestamp) =>
      sequenceNr >= criteria.minSequenceNr && sequenceNr <= criteria.maxSequenceNr &&
      timestamp >= criteria.minTimestamp && timestamp <= criteria.maxTimestamp
    }

  /** Bounds that are equal to a value, or just next to it. Often there is no bound. */
  private def bound(values: Iterable[Long], none: Long): Gen[Long] =
    Gen.frequency(
      1 -> Gen.const(none),
      2 -> Gen.oneOf(values.toList.flatMap(value => List(value - 1, value, value + 1)))
    )

  private val anyCriteria: Gen[SnapshotSelectionCriteria] =
    for {
      maxSequenceNr <- bound(snapshots.keys, none = Long.MaxValue)
      maxTimestamp  <- bound(snapshots.values, none = Long.MaxValue)
      minSequenceNr <- bound(snapshots.keys, none = 0L)
      minTimestamp  <- bound(snapshots.values, none = 0L)
    } yield SnapshotSelectionCriteria(maxSequenceNr, maxTimestamp, minSequenceNr, minTimestamp)

  private def writeSnapshots(): String = {
    val pid = newPid()
    snapshots.foreach { case (sequenceNr, timestamp) => writeSnapshot(pid, sequenceNr, timestamp) }
    pid
  }

  private def deleteSnapshots(pid: String, criteria: SnapshotSelectionCriteria): Unit = {
    val entity = start(pid)
    entity ! TestEntity.DeleteSnapshots(criteria)
    expectMsg(DeleteSnapshotsSuccess(criteria))
    stop(entity)
  }

  "Recovery" must {

    "start from the last one of the snapshots that match all criteria" in {
      val pid = writeSnapshots()
      forAll(anyCriteria, minSuccessful(60)) { criteria =>
        val expected = matching(criteria).keys.maxOption
        val state    = recover(pid, Recovery(fromSnapshot = criteria))
        state.lastSequenceNr shouldBe expected.getOrElse(0L)
        state.events shouldBe expected.map(sequenceNr => s"state-$sequenceNr").toList
      }
    }

    "ignore the snapshots after the sequence number where the recovery ends" in {
      val pid = writeSnapshots()
      recover(pid, Recovery(toSequenceNr = 39)).events shouldBe List("state-30")
      recover(pid, Recovery(SnapshotSelectionCriteria(maxTimestamp = 250), toSequenceNr = 39)).events shouldBe
        List("state-20")
    }
  }

  "Deleting snapshots" must {

    "delete those that match all criteria, and no others" in {
      forAll(anyCriteria, minSuccessful(30)) { criteria =>
        val pid = writeSnapshots()
        deleteSnapshots(pid, criteria)
        snapshotsOf(pid) shouldBe snapshots -- matching(criteria).keys
      }
    }

    // Pekko Persistence Cassandra ignores the minimum time, and deletes the older snapshots too.
    "keep those that are older than the minimum time" in {
      val pid = writeSnapshots()
      deleteSnapshots(pid, SnapshotSelectionCriteria(minTimestamp = 300))
      snapshotsOf(pid) shouldBe Map(20L -> 100L, 40L -> 200L)
    }

    "work for more snapshots than one batch may have" in {
      val pid = newPid()
      // Every second one is old.
      (1L to 250L).foreach(n => writeSnapshot(pid, n, timestamp = if (n % 2 == 0) 1000 else 2000))
      deleteSnapshots(pid, SnapshotSelectionCriteria(maxTimestamp = 1000))
      snapshotsOf(pid).keySet shouldBe (1L to 250L by 2).toSet
    }

    "not touch the snapshots of other persistence ids" in {
      val pid   = writeSnapshots()
      val other = writeSnapshots()
      deleteSnapshots(pid, SnapshotSelectionCriteria.Latest)
      deleteSnapshots(pid, SnapshotSelectionCriteria(maxTimestamp = 1000))
      snapshotsOf(pid) shouldBe empty
      snapshotsOf(other) shouldBe snapshots
    }
  }
}
