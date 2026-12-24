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

import com.naturaltransformation.pekko.scylladb.TestEntity.TakeSnapshot
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures}

import org.apache.pekko.actor.ActorRef
import org.apache.pekko.persistence.query.NoOffset
import org.apache.pekko.persistence.{Recovery, SaveSnapshotSuccess, SnapshotSelectionCriteria}

/**
 * A persistent actor doesn't always replay all of its events. The tags must be right anyway: events that the actor
 * doesn't replay are repaired too, and the numbers of new events go on after the last one.
 *
 * If they started from 1 again then queries would drop the new events as duplicates.
 */
class TagRecoverySnapshotSpec extends ScyllaSpec(TagRecoverySpec.Config) with TagFixtures {

  private def takeSnapshot(entity: ActorRef): Unit = {
    entity ! TakeSnapshot
    expectMsgType[SaveSnapshotSuccess]
  }

  /** Persists four events, with a snapshot after the second one. */
  private def fourEventsWithSnapshot(pid: String, tag: String): Unit = {
    val entity = start(pid)
    persistTagged(entity, Set(tag), "1", "2")
    takeSnapshot(entity)
    persistTagged(entity, Set(tag), "3", "4")
    stop(entity)
  }

  "Recovery from a snapshot" must {

    "repair events from before and after the snapshot" in {
      val (pid, tag) = (newPid(), newTag())
      fourEventsWithSnapshot(pid, tag)
      loseTagWrites(tag, pid)

      val entity = start(pid)
      stateOf(entity).replayed shouldBe 2 // so the first two were not replayed
      persistTagged(entity, Set(tag), "5")
      tagNumbers(tag, pid) shouldBe numbered(1L to 5L)
      currentEventsOfTag(tag) shouldBe List("1", "2", "3", "4", "5")
    }

    "repair the event right before the snapshot, when it is the only one that is missing" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      persistTagged(entity, Set(tag), "1", "2", "3")
      takeSnapshot(entity)
      stop(entity)
      loseTagWrites(tag, pid, after = 2)

      // The snapshot is the latest state. There is nothing to replay.
      val again = start(pid)
      stateOf(again).replayed shouldBe 0
      tagNumbers(tag, pid) shouldBe numbered(1L to 3L)
      persistTagged(again, Set(tag), "4")
      currentEventsOfTag(tag) shouldBe List("1", "2", "3", "4")
    }

    "go on with the numbers when nothing is missing and there is nothing to replay" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      persistTagged(entity, Set(tag), "1", "2", "3")
      takeSnapshot(entity)
      stop(entity)

      persistTagged(start(pid), Set(tag), "4", "5")
      tagNumbers(tag, pid) shouldBe numbered(1L to 5L)
      currentEventsOfTag(tag) shouldBe List("1", "2", "3", "4", "5")
    }
  }

  // When a recovery replays nothing although there are later events, Pekko Persistence Cassandra doesn't give the last
  // numbers to the tag writers. So in the first two cases new events start from 1 again there.
  List(
    "without any replay"               -> Recovery.none,
    "with replay of the first events"  -> Recovery(toSequenceNr = 2),
    "with a limited number of replays" -> Recovery(fromSnapshot = SnapshotSelectionCriteria.None, replayMax = 1),
    "without its snapshot"             -> Recovery(fromSnapshot = SnapshotSelectionCriteria.None)
  ).foreach { case (kind, recovery) =>
    s"Recovery $kind" must {

      "go on with the numbers, so that queries deliver all events" in {
        val (pid, tag) = (newPid(), newTag())
        fourEventsWithSnapshot(pid, tag)

        withProbe(queries.eventsByTag(tag, NoOffset).map(_.event)) { probe =>
          probe.request(10).expectNext("1", "2", "3", "4")
          val entity = start(pid, recovery)
          stateOf(entity).lastSequenceNr shouldBe 4
          persistTagged(entity, Set(tag), "5", "6")
          tagNumbers(tag, pid) shouldBe numbered(1L to 6L)
          probe.expectNext("5", "6")
        }
        currentEventsOfTag(tag) shouldBe List("1", "2", "3", "4", "5", "6")
      }

      "repair missing events before new ones are written" in {
        val (pid, tag) = (newPid(), newTag())
        fourEventsWithSnapshot(pid, tag)
        loseTagWrites(tag, pid, after = 1)

        persistTagged(start(pid, recovery), Set(tag), "5")
        tagNumbers(tag, pid) shouldBe numbered(1L to 5L)
        currentEventsOfTag(tag) shouldBe List("1", "2", "3", "4", "5")
      }

      "number the events of a new tag from 1" in {
        val (pid, tag, newOne) = (newPid(), newTag(), newTag())
        fourEventsWithSnapshot(pid, tag)

        persistTagged(start(pid, recovery), Set(newOne), "5", "6")
        tagNumbers(newOne, pid) shouldBe numbered(5L to 6L)
        currentEventsOfTag(newOne) shouldBe List("5", "6")
      }
    }
  }
}
