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

import java.nio.ByteBuffer

import scala.concurrent.duration._
import scala.util.Random

import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TestEntity}

import org.apache.pekko.actor.{ActorRef, ActorSystem}
import org.apache.pekko.persistence._
import org.apache.pekko.testkit.EventFilter
import org.apache.pekko.util.ByteString

/** Loading snapshots, also when some of them can't be read. */
class SnapshotRecoverySpec extends ScyllaSpec with SnapshotRows {

  private val events = (1 to 10).map(n => s"e-$n").toList

  /** Writes 10 events, and takes a snapshot after every second one. */
  private def entityWithSnapshots(): String = {
    val pid    = newPid()
    val entity = start(pid)
    events.grouped(2).foreach { two =>
      persist(entity, two: _*)
      takeSnapshot(entity)
    }
    stop(entity)
    snapshotsOf(pid).keySet shouldBe Set(2L, 4L, 6L, 8L, 10L)
    pid
  }

  private def takeSnapshot(entity: ActorRef): Unit = {
    entity ! TestEntity.TakeSnapshot
    expectMsgType[SaveSnapshotSuccess]
  }

  private def update(pid: String, sequenceNrs: Seq[Long])(change: String, values: Any*): Unit =
    sequenceNrs.foreach { sequenceNr =>
      cql(
        s"UPDATE $snapshotTable SET $change WHERE persistence_id = ? AND sequence_nr = ?",
        (values :+ pid :+ sequenceNr): _*
      )
    }

  /** No serializer has this id. That happens when a new version of the application is rolled back, for example. */
  private def breakSnapshots(pid: String, sequenceNrs: Long*): Unit =
    update(pid, sequenceNrs)("ser_id = ?", 9999)

  private def expectFailedRecovery(pid: String, in: ActorSystem = system): Unit =
    expectTerminated(watch(in.actorOf(TestEntity.props(pid))), 30.seconds)

  "Recovery" must {

    "start from the last snapshot, and replay only the events after it" in {
      val pid    = entityWithSnapshots()
      val entity = start(pid)
      stateOf(entity) shouldBe TestEntity.State(events, replayed = 0, lastSequenceNr = 10)
      persist(entity, "e-11", "e-12")
      stop(entity)

      recover(pid) shouldBe TestEntity.State(events ::: List("e-11", "e-12"), replayed = 2, lastSequenceNr = 12)
    }

    "try older snapshots when the last ones can't be read" in {
      val pid = entityWithSnapshots()
      breakSnapshots(pid, 10, 8)

      recover(pid) shouldBe TestEntity.State(events, replayed = 4, lastSequenceNr = 10)
    }

    "try an older snapshot whatever is wrong with the last one" in {
      val broken = List[String => Unit](
        pid => update(pid, List(10))("ser_id = ?", 9999),
        pid => update(pid, List(10))("snapshot_data = ?", ByteBuffer.wrap(Array[Byte](1, 2, 3))),
        pid => update(pid, List(10))("snapshot_data = null"),
        pid => update(pid, List(10))("ser_id = null, ser_manifest = null, snapshot_data = null")
      )
      broken.foreach { break =>
        val pid = entityWithSnapshots()
        break(pid)
        recover(pid) shouldBe TestEntity.State(events, replayed = 2, lastSequenceNr = 10)
      }
    }

    "give up after three snapshots, which is the default of max-load-attempts" in {
      val pid = entityWithSnapshots()
      breakSnapshots(pid, 10, 8, 6)

      EventFilter.warning(start = "Failed to load snapshot", occurrences = 3).intercept {
        expectFailedRecovery(pid)
      }

      // The snapshot with sequence number 4 is fine. With one more attempt it is found.
      val patient = newSystem("pekko.persistence.scylladb.snapshot.max-load-attempts = 4")
      try stateOf(start(pid, in = patient)) shouldBe TestEntity.State(events, replayed = 6, lastSequenceNr = 10)
      finally shutdown(patient)
    }

    "count only attempts with snapshots that match the criteria" in {
      val pid = entityWithSnapshots()
      breakSnapshots(pid, 10, 8, 6)
      // Makes the broken snapshots newer than the others.
      update(pid, List(10L, 8L, 6L))("timestamp = ?", 2000L)
      update(pid, List(4L, 2L))("timestamp = ?", 1000L)

      recover(pid, Recovery(SnapshotSelectionCriteria(maxSequenceNr = 8))).replayed shouldBe 6
      recover(pid, Recovery(SnapshotSelectionCriteria(maxTimestamp = 1500))).replayed shouldBe 6
    }

    "fail when none of the snapshots can be read" in {
      // Replaying all events would be wrong if the first ones have been deleted.
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, "a", "b")
      takeSnapshot(entity)
      stop(entity)
      breakSnapshots(pid, 2)

      expectFailedRecovery(pid)
    }

    "use a new snapshot that replaces a broken one" in {
      val pid = entityWithSnapshots()
      breakSnapshots(pid, 10)
      val entity = start(pid)
      takeSnapshot(entity)
      stop(entity)

      recover(pid).replayed shouldBe 0
    }
  }

  "A snapshot" must {

    /** Saves a snapshot, and returns what the next recovery gets. */
    def saveAndLoad(snapshot: Any): (SnapshotMetadata, SnapshotOffer) = {
      val pid    = newPid()
      val writer = watch(system.actorOf(SnapshotActor.props(pid, testActor)))
      expectMsg(RecoveryCompleted)
      writer ! SnapshotActor.Save(snapshot)
      val saved = expectMsgType[SaveSnapshotSuccess](60.seconds).metadata
      system.stop(writer)
      expectTerminated(writer)

      val reader = system.actorOf(SnapshotActor.props(pid, testActor))
      val offer  = expectMsgType[SnapshotOffer](60.seconds)
      expectMsg(RecoveryCompleted)
      system.stop(reader)
      saved -> offer
    }

    "be offered with the sequence number and time of when it was saved" in {
      val before         = System.currentTimeMillis()
      val (saved, offer) = saveAndLoad("state")
      offer.snapshot shouldBe "state"
      offer.metadata shouldBe saved
      offer.metadata.timestamp should (be >= before and be <= System.currentTimeMillis())
      offer.metadata.metadata shouldBe None
    }

    "have a size of several megabytes" in {
      val bytes = new Array[Byte](5 * 1024 * 1024)
      new Random(42).nextBytes(bytes)
      val (_, offer) = saveAndLoad(ByteString(bytes))
      // Don't use shouldBe, because it would print all bytes.
      (offer.snapshot == ByteString(bytes)) shouldBe true
    }

    "be reported as failed when it can't be serialized" in {
      val entity = system.actorOf(SnapshotActor.props(newPid(), testActor))
      expectMsg(RecoveryCompleted)
      entity ! SnapshotActor.Save(new NotSerializable)
      expectMsgType[SaveSnapshotFailure]
      entity ! SnapshotActor.Save("fine")
      expectMsgType[SaveSnapshotSuccess]
    }

    "be deleted by its sequence number" in {
      val pid = newPid()
      (1L to 3L).foreach(n => writeSnapshot(pid, n, timestamp = n))
      val entity = system.actorOf(SnapshotActor.props(pid, testActor))
      expectMsgType[SnapshotOffer].metadata.sequenceNr shouldBe 3
      expectMsg(RecoveryCompleted)
      entity ! SnapshotActor.Delete(2)
      expectMsgType[DeleteSnapshotSuccess].metadata.sequenceNr shouldBe 2
      snapshotsOf(pid).keySet shouldBe Set(1L, 3L)
    }
  }
}

private class NotSerializable
