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

package com.naturaltransformation.pekko.scylladb.journal

import scala.concurrent.duration._

import com.naturaltransformation.pekko.scylladb.TestEntity
import com.naturaltransformation.pekko.scylladb.TestEntity.State
import com.naturaltransformation.pekko.scylladb.journal.ObservedEntity.RecoveryFailed

import org.apache.pekko.testkit.TestProbe

/**
 * Events that should be in the messages table, but are not there.
 *
 * Without tags, because the search for missing tag writes reads the events too, and would notice it before the replay.
 */
abstract class MissingEvents(overrides: String) extends JournalSuite(JournalSuite.withoutTags + s"""
      pekko.persistence.scylladb.journal.target-partition-size = 4
      $overrides
    """) {

  /** The persistence id of an actor that has persisted 10 events, but some of them are not in the table. */
  def persistedWithout(missing: Int*): String = {
    val pid    = newPid()
    val entity = start(pid)
    persist(entity, events(1 to 10): _*)
    stop(entity)
    missing.foreach(remove(pid, _))
    pid
  }

  /** Removes the row of an event, without telling the journal. Gives back its content. */
  def remove(pid: String, sequenceNr: Int): String = {
    val row     = "persistence_id = ? AND partition_nr = ? AND sequence_nr = ?"
    val key     = List(pid, (sequenceNr - 1) / 4L, sequenceNr.toLong)
    val content = cql(s"SELECT JSON * FROM $keyspace.messages WHERE $row", key: _*).head.getString(0)
    cql(s"DELETE FROM $keyspace.messages WHERE $row", key: _*)
    content
  }

  /** The recovery must fail, and tell which event is the first one that is missing. */
  def expectFailure(pid: String, firstMissing: Int): Unit = {
    val observer = TestProbe()
    val entity   = watch(system.actorOf(ObservedEntity.props(pid, observer.ref)))
    val cause    = observer.expectMsgType[RecoveryFailed](60.seconds).cause
    cause.getMessage should include(s"Sequence number [$firstMissing] still missing")
    cause.getMessage should include(pid)
    expectTerminated(entity, 30.seconds)
  }

  /** The event appears while the recovery is looking for it. */
  def recoverWithLateEvent(sequenceNr: Int): Unit = {
    val pid     = persistedWithout()
    val content = remove(pid, sequenceNr)
    val entity  = system.actorOf(TestEntity.props(pid))
    entity ! TestEntity.GetState
    expectNoMessage(300.millis)
    cql(s"INSERT INTO $keyspace.messages JSON ?", content)
    expectMsg(30.seconds, allReplayed(10))
    stop(entity)
  }
}

class MissingEventsSpec
    extends MissingEvents("pekko.persistence.scylladb.query.events-by-persistence-id-gap-timeout = 3s") {

  "A recovery that doesn't find an event" must {

    "fail, because the state would be wrong without it" in {
      // in the middle of a partition, at the start of one, and a whole partition
      List(List(3), List(5), List(5, 6, 7, 8)).foreach { missing =>
        withClue(s"without $missing: ")(expectFailure(persistedWithout(missing: _*), missing.head))
      }
    }

    "wait for a short time, because the event can be late" in recoverWithLateEvent(6)

    "not notice events that it doesn't need" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, events(1 to 6): _*)
      takeSnapshot(entity)
      persist(entity, events(7 to 10): _*)
      stop(entity)
      (1 to 6).foreach(remove(pid, _))
      recover(pid) shouldBe State(events(1 to 10), replayed = 4, lastSequenceNr = 10)
    }
  }
}

/** Pekko asks for the events in batches: here for 1 to 5, and then for 6 to 10. */
class MissingEventsInBatchesSpec extends MissingEvents("""
      pekko.persistence.scylladb.query.events-by-persistence-id-gap-timeout = 3s
      pekko.persistence.scylladb.journal.replay-batch-size = 5
    """) {

  "A recovery in batches" must {

    // Without this it would get a batch with fewer events, and go on with the next one.
    "fail when events are missing at the start or at the end of a batch" in {
      List(List(4), List(5), List(4, 5), List(1, 2, 3, 4, 5), List(6)).foreach { missing =>
        withClue(s"without $missing: ")(expectFailure(persistedWithout(missing: _*), missing.head))
      }
    }

    "wait for the last event of a batch when it is late" in recoverWithLateEvent(5)
  }

  "A row without an event" must {
    // Akka Persistence Cassandra before version 0.10 has written these.
    "fail the recovery with an explanation" in {
      val pid = newPid()
      cql(
        s"INSERT INTO $keyspace.messages (persistence_id, partition_nr, sequence_nr, timestamp) VALUES (?, 0, 1, now())",
        pid
      )
      val observer = TestProbe()
      system.actorOf(ObservedEntity.props(pid, observer.ref))
      val message = observer.expectMsgType[RecoveryFailed](30.seconds).cause.getMessage
      message should (include(pid) and include("docs/migration.md"))
    }
  }
}

class MissingEventsAllowedSpec
    extends MissingEvents("pekko.persistence.scylladb.query.gap-free-sequence-numbers = off") {

  "A recovery with gap-free-sequence-numbers = off" must {

    "skip what is missing" in {
      List(List(3), List(5), List(5, 6, 7, 8), List(1, 2)).foreach { missing =>
        withClue(s"without $missing: ") {
          val found = (1 to 10).diff(missing)
          recover(persistedWithout(missing: _*)) shouldBe State(events(found), found.size, lastSequenceNr = 10)
        }
      }
    }
  }
}
