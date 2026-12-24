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

import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, StoredRows, TestEntity}

import org.apache.pekko.stream.scaladsl.Sink

/** Deleting events with the cleanup tool. Partitions are small, so that the events are in several of them. */
class CleanupEventsSpec
    extends ScyllaSpec("""
      pekko.persistence.scylladb {
        journal.target-partition-size = 10
        # The journal writes tag_scanning some time after the events. That must not happen after a delete here.
        events-by-tag.scanning-flush-interval = 1h
      }
    """)
    with StoredRows {

  private lazy val cleanup = newCleanup()

  private def newEntity(events: Int): String = {
    val pid = newPid()
    withEntity(pid)(persist(_, tagged(1, events): _*))
    pid
  }

  private def persistenceIds: Seq[String] = queries.currentPersistenceIds().runWith(Sink.seq).futureValue

  /** What a persistent actor is told, and the sequence number that its next event gets. */
  private def expectRecovery(pid: String, events: List[Any], lastSequenceNr: Long): Unit =
    withEntity(pid) { entity =>
      stateOf(entity) shouldBe TestEntity.State(events, events.size, lastSequenceNr)
      persist(entity, "next")
      storedSequenceNrs(pid).last shouldBe lastSequenceNr + 1
    }

  "deleteAllEvents" must {

    "delete all rows, but not forget the sequence number" in {
      val pid = newEntity(events = 35)
      cleanup.deleteAllEvents(pid, neverUsePersistenceIdAgain = false).futureValue

      storedSequenceNrs(pid) shouldBe Nil
      deletedTo(pid) shouldBe Some(35)
      persistenceIds should contain(pid)
      expectRecovery(pid, events = Nil, lastSequenceNr = 35)
    }

    "leave nothing behind when the persistence id is never used again" in {
      val pid = newEntity(events = 35)
      cleanup.deleteAllEvents(pid, neverUsePersistenceIdAgain = true).futureValue

      stored(pid) shouldBe Map.empty
      persistenceIds should not contain pid
      // Nobody should do this. But if somebody does, it is like a new persistence id.
      expectRecovery(pid, events = Nil, lastSequenceNr = 0)
    }

    "not delete snapshots" in {
      val pid = newPid()
      withEntity(pid) { entity =>
        persist(entity, "a", "b")
        takeSnapshot(entity)
        persist(entity, "c")
      }
      cleanup.deleteAllEvents(pid, neverUsePersistenceIdAgain = false).futureValue
      recover(pid) shouldBe TestEntity.State(List("a", "b"), replayed = 0, lastSequenceNr = 3)
    }

    "delete what is left after an earlier delete" in {
      val pid = newEntity(events = 25)
      cleanup.deleteEventsTo(pid, 12).futureValue
      cleanup.deleteAllEvents(pid, neverUsePersistenceIdAgain = false).futureValue
      storedSequenceNrs(pid) shouldBe Nil
      deletedTo(pid) shouldBe Some(25)
      // Doing it twice is fine.
      cleanup.deleteAllEvents(pid, neverUsePersistenceIdAgain = false).futureValue
      deletedTo(pid) shouldBe Some(25)
    }

    "delete what is left after an earlier attempt that has failed" in {
      List(true, false).foreach { neverUseAgain =>
        val pid = newEntity(events = 35)
        // First the events are marked as deleted. It failed after that, so all rows are still there.
        cql(s"INSERT INTO $keyspace.metadata (persistence_id, deleted_to) VALUES (?, ?)", pid, 35L)
        cleanup.deleteAllEvents(pid, neverUseAgain).futureValue
        storedSequenceNrs(pid) shouldBe Nil
      }
    }

    "do that also when there are new events since then" in {
      val pid = newEntity(events = 35)
      cql(s"INSERT INTO $keyspace.metadata (persistence_id, deleted_to) VALUES (?, ?)", pid, 35L)
      withEntity(pid)(persist(_, tagged(36, 40): _*))
      cleanup.deleteAllEvents(pid, neverUsePersistenceIdAgain = true).futureValue
      storedSequenceNrs(pid) shouldBe Nil
    }

    "accept a persistence id that doesn't exist" in {
      val pid = newPid()
      cleanup.deleteAllEvents(pid, neverUsePersistenceIdAgain = false).futureValue
      cleanup.deleteAllEvents(pid, neverUsePersistenceIdAgain = true).futureValue
      stored(pid) shouldBe Map.empty
    }

    "delete the events of all persistence ids in a list, and of no others" in {
      val pids  = List.fill(5)(newEntity(events = 12))
      val other = newEntity(events = 12)
      cleanup.deleteAllEvents(pids, neverUsePersistenceIdAgain = true).futureValue

      pids.foreach(pid => stored(pid) shouldBe Map.empty)
      storedSequenceNrs(other) shouldBe (1 to 12)
      persistenceIds should contain(other)
    }
  }

  "deleteEventsTo" must {

    "delete the events up to and including the given one" in {
      val pid = newEntity(events = 35)
      cleanup.deleteEventsTo(pid, 25).futureValue

      storedSequenceNrs(pid) shouldBe (26 to 35)
      deletedTo(pid) shouldBe Some(25)
      expectRecovery(pid, (26 to 35).map(n => s"e-$n").toList, lastSequenceNr = 35)
    }

    "find events that an atomic write has moved to the next partition" in {
      val pid = newPid()
      withEntity(pid) { entity =>
        persist(entity, tagged(1, 8): _*)
        // The last one belongs to the second partition, so all of them are written there.
        entity ! TestEntity.PersistAll(tagged(9, 13))
        expectMsg(TestEntity.Persisted)
      }
      cleanup.deleteEventsTo(pid, 10).futureValue
      storedSequenceNrs(pid) shouldBe (11 to 13)
    }

    "never go back to a lower sequence number" in {
      val pid = newEntity(events = 15)
      cleanup.deleteEventsTo(pid, 12).futureValue
      cleanup.deleteEventsTo(pid, 5).futureValue
      deletedTo(pid) shouldBe Some(12)
      storedSequenceNrs(pid) shouldBe (13 to 15)
    }

    // Pekko Persistence Cassandra stores the number as it is. The next event would get the number after it, and the
    // delete would visit all partitions up to there.
    "stop at the last event when the given number is far above it" in {
      List(16L, 1000000000000L, Long.MaxValue - 1, Long.MaxValue).foreach { farAbove =>
        val pid = newEntity(events = 15)
        cleanup.deleteEventsTo(pid, farAbove).futureValue
        storedSequenceNrs(pid) shouldBe Nil
        deletedTo(pid) shouldBe Some(15)
        expectRecovery(pid, events = Nil, lastSequenceNr = 15)
      }
    }

    "write nothing for a persistence id that doesn't exist" in {
      List(1L, 1000000000000L, Long.MaxValue).foreach { toSequenceNr =>
        val pid = newPid()
        cleanup.deleteEventsTo(pid, toSequenceNr).futureValue
        stored(pid) shouldBe Map.empty
        recover(pid).lastSequenceNr shouldBe 0
      }
    }
  }
}
