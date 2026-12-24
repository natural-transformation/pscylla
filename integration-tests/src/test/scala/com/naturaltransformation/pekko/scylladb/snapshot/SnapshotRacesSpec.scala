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

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.TimeUnit

import scala.concurrent.duration._
import scala.util.Try

import com.datastax.oss.driver.api.core.cql.BoundStatement

import com.naturaltransformation.pekko.scylladb.ControlledRequests._
import com.naturaltransformation.pekko.scylladb.TestEntity.State
import com.naturaltransformation.pekko.scylladb.journal.ObservedEntity.RecoveryFailed
import com.naturaltransformation.pekko.scylladb.journal.JournalSuite
import com.naturaltransformation.pekko.scylladb.{ControlledRequests, TestEntity}

import org.apache.pekko.actor.{ActorRef, PoisonPill}
import org.apache.pekko.persistence._
import org.apache.pekko.testkit.TestProbe

/** Snapshots that are saved, deleted and loaded at the same time. */
class SnapshotRacesSpec
    extends JournalSuite(JournalSuite.withoutTags + ControlledRequests.config)
    with SnapshotRows
    with ControlledRequests {

  private def isSave(cql: String): Boolean           = cql.startsWith("INSERT INTO") && cql.contains("snapshot_data")
  private def isDelete(cql: String): Boolean         = cql.startsWith("DELETE FROM") && cql.contains(".snapshots")
  private def isLoad(cql: String): Boolean           = cql.startsWith("SELECT") && cql.contains("snapshot_data")
  private def isMetadataSelect(cql: String): Boolean =
    cql.startsWith("SELECT") && cql.contains(".snapshots") && !isLoad(cql)

  private def isString(statement: BoundStatement, content: String): Boolean =
    UTF_8.decode(statement.getByteBuffer("snapshot_data")).toString == content

  /** An actor that has a snapshot of its last event, and has deleted its events. */
  private def withSnapshotOnly(pid: String): (ActorRef, SnapshotMetadata) = {
    val entity = start(pid)
    persist(entity, events(1 to 3): _*)
    entity ! TestEntity.TakeSnapshot
    val saved = expectMsgType[SaveSnapshotSuccess](30.seconds).metadata
    entity ! TestEntity.DeleteTo(3)
    expectMsg(30.seconds, DeleteMessagesSuccess(3))
    (entity, saved)
  }

  /** Two answers, and one of them says that a snapshot has been saved. */
  private def expectSaved(): Unit =
    receiveN(2, 30.seconds).collect { case success: SaveSnapshotSuccess => success } should have size 1

  "A snapshot that replaces one with the same sequence number" must {

    // An actor that only has snapshots always has sequence number 0.
    "be the one that is loaded, also when the older one takes longer to save" in {
      val pid    = newPid()
      val probe  = TestProbe()
      val writer = watch(system.actorOf(SnapshotActor.props(pid, probe.ref)))
      probe.expectMsg(30.seconds, RecoveryCompleted)
      val newerIsSaved = signal()
      withRule {
        case (cql, statement: BoundStatement) if isSave(cql) =>
          if (isString(statement, "older")) sendAfter(newerIsSaved) else tell(newerIsSaved)
      } {
        writer ! SnapshotActor.Save("older")
        writer ! SnapshotActor.Save("newer")
        probe.receiveN(2, 30.seconds).foreach(_ shouldBe a[SaveSnapshotSuccess])
      }
      system.stop(writer)
      expectTerminated(writer)

      val reader = system.actorOf(SnapshotActor.props(pid, probe.ref))
      probe.expectMsgType[SnapshotOffer](30.seconds).snapshot shouldBe "newer"
      system.stop(reader)
    }

    // For example a timer that saves a snapshot every day, and deletes those that are older than a day. When there were
    // no new events, both have the same sequence number.
    List("before", "after").foreach { order =>
      s"survive when the older one is deleted because of its time, right $order it is saved" in {
        val pid             = newPid()
        val (entity, older) = withSnapshotOnly(pid)
        Thread.sleep(5) // the next one has a later time
        val (selected, saved) = (signal(), signal())
        withRule {
          // The delete finds the older one, because the new one is still on its way.
          case (cql, _) if isMetadataSelect(cql) => tell(selected)
          case (cql, _) if isSave(cql)           => sendAfter(selected).andThen(tell(saved))
          case (cql, _) if isDelete(cql)         => sendAfter(saved)
        } {
          val delete   = TestEntity.DeleteSnapshots(SnapshotSelectionCriteria(maxTimestamp = older.timestamp))
          val commands = List(delete, TestEntity.TakeSnapshot)
          (if (order == "before") commands else commands.reverse).foreach(entity ! _)
          expectSaved()
        }
        stop(entity)
        recover(pid) shouldBe State(events(1 to 3), replayed = 0, lastSequenceNr = 3)
      }
    }
  }

  "A snapshot that is saved after deleteSnapshots(Latest)" must {
    "survive, also when the delete takes longer" in {
      val pid         = newPid()
      val (entity, _) = withSnapshotOnly(pid)
      persist(entity, event(4))
      val saved = signal()
      withRule {
        case (cql, _) if isSave(cql)   => tell(saved)
        case (cql, _) if isDelete(cql) => sendAfter(saved)
      } {
        entity ! TestEntity.DeleteSnapshots(SnapshotSelectionCriteria.Latest)
        entity ! TestEntity.TakeSnapshot
        expectSaved()
      }
      entity ! TestEntity.DeleteTo(4) // the snapshot has been saved, so its events are not needed any more
      expectMsg(30.seconds, DeleteMessagesSuccess(4))
      stop(entity)
      recover(pid) shouldBe State(events(1 to 4), replayed = 0, lastSequenceNr = 4)
    }
  }

  "The last good snapshot" must {
    "survive when saving another one with the same sequence number fails" in {
      val pid         = newPid()
      val (entity, _) = withSnapshotOnly(pid)
      val deleted     = signal()
      withRule {
        case (cql, _) if isSave(cql)   => noAnswer
        case (cql, _) if isDelete(cql) => tell(deleted)
      } {
        entity ! TestEntity.TakeSnapshot
        expectMsgType[SaveSnapshotFailure](30.seconds)
        // Pekko cleans up after a failed save, but doesn't tell when that is done.
        Try(deleted.get(1, TimeUnit.SECONDS))
      }
      stop(entity)
      recover(pid) shouldBe State(events(1 to 3), replayed = 0, lastSequenceNr = 3)
    }
  }

  "A recovery" must {

    "fail when the last snapshot can't be read in time, because events after an older one may have been deleted" in {
      val pid        = newPid()
      val (first, _) = withSnapshotOnly(pid)
      persist(first, event(4), event(5))
      takeSnapshot(first)
      first ! TestEntity.DeleteTo(5)
      expectMsg(30.seconds, DeleteMessagesSuccess(5))
      stop(first)
      snapshotsOf(pid).keySet shouldBe Set(3L, 5L)

      withRule {
        case (cql, statement: BoundStatement) if isLoad(cql) && statement.getLong(1) == 5 => noAnswer
      }(nextIncarnation(pid)) shouldBe a[RecoveryFailed]
      // It works when it is tried again.
      nextIncarnation(pid) shouldBe State(events(1 to 5), replayed = 0, lastSequenceNr = 5)
    }

    "not go on without a snapshot when the one that it has found is replaced at that moment" in {
      val pid        = newPid()
      val (first, _) = withSnapshotOnly(pid)
      persist(first, event(4))
      watch(first)
      val (selected, saved) = (signal(), signal())
      withRule {
        // The next incarnation finds the old snapshot, and then the requests of the first one are executed.
        case (cql, _) if isMetadataSelect(cql) => tell(selected)
        case (cql, _) if isDelete(cql)         => sendAfter(selected)
        case (cql, _) if isSave(cql)           => sendAfter(selected).andThen(tell(saved))
        case (cql, _) if isLoad(cql)           => sendAfter(saved)
      } {
        first ! TestEntity.DeleteSnapshots(SnapshotSelectionCriteria.Latest)
        first ! TestEntity.TakeSnapshot
        first ! PoisonPill
        expectTerminated(first, 30.seconds)
        nextIncarnation(pid) shouldBe State(events(1 to 4), replayed = 0, lastSequenceNr = 4)
      }
    }
  }
}
