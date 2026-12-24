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

import com.naturaltransformation.pekko.scylladb.TestEntity.State

import org.apache.pekko.persistence.{Recovery, SnapshotSelectionCriteria}

/**
 * Everything is small here: partitions, batches of writes, batches of a replay, and pages of a result. So the events
 * cross every boundary that there is.
 */
class RecoverySpec extends JournalSuite("""
      pekko.persistence.scylladb.journal {
        target-partition-size = 5
        max-message-batch-size = 3
        replay-batch-size = 4
      }
      datastax-java-driver.basic.request.page-size = 3
    """) {

  /** The persistence id of an actor that has persisted this many events, and has stopped. */
  private def persisted(count: Int): String = {
    val pid    = newPid()
    val entity = start(pid)
    persist(entity, events(1 to count): _*)
    stop(entity)
    pid
  }

  "A recovery" must {

    "replay events that were persisted one by one, also in several incarnations" in {
      val pid    = persisted(13)
      val second = start(pid)
      stateOf(second) shouldBe allReplayed(13)
      persist(second, events(14 to 22): _*)
      stateOf(second) shouldBe State(events(1 to 22), replayed = 13, lastSequenceNr = 22)
      stop(second)

      recover(pid) shouldBe allReplayed(22)
      currentEvents(pid) shouldBe events(1 to 22)
    }

    "replay events that were persisted without waiting, more than fit in one batch" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, event(1))
      persistAsync(entity, events(2 to 60))
      stateOf(entity) shouldBe State(events(1 to 60), replayed = 0, lastSequenceNr = 60)
      stop(entity)

      recover(pid) shouldBe allReplayed(60)
      currentEvents(pid) shouldBe events(1 to 60)
    }

    "replay the events that another node has persisted" in {
      // The tables are there already.
      val otherNode = newSystem("""
        pekko.persistence.scylladb.journal { keyspace-autocreate = off, tables-autocreate = off }
        pekko.persistence.scylladb.snapshot { keyspace-autocreate = off, tables-autocreate = off }
      """)
      try {
        val pid  = persisted(7)
        val away = start(pid, in = otherNode)
        stateOf(away) shouldBe allReplayed(7)
        persist(away, events(8 to 12): _*)
        stop(away)
        recover(pid) shouldBe allReplayed(12)
      } finally shutdown(otherNode, 30.seconds)
    }

    "replay events that are empty" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, "", event(2), "")
      stop(entity)
      recover(pid) shouldBe State(List("", event(2), ""), replayed = 3, lastSequenceNr = 3)
    }

    "find nothing for a new persistence id" in {
      recover(newPid()) shouldBe allReplayed(0)
    }

    "keep persistence ids apart, also when one is the start of the other" in {
      val pid      = newPid()
      val pids     = List(pid, pid + "-1", pid + "1")
      val entities = pids.map(start(_))
      (1 to 7).foreach(nr => pids.zip(entities).foreach { case (id, entity) => persist(entity, s"$id-$nr") })
      entities.foreach(stop)
      pids.foreach(id => recover(id).events shouldBe (1 to 7).map(nr => s"$id-$nr"))
    }

    "accept any characters in a persistence id" in {
      List("with space", "quote'and\"double", "pipe|Entity|id", "ünï-コード-🚀", "%_;--", "a" * 1000).foreach { id =>
        val pid    = s"${newPid()} $id"
        val entity = start(pid)
        persist(entity, events(1 to 6): _*)
        stop(entity)
        recover(pid) shouldBe allReplayed(6)
      }
    }
  }

  "A recovery with limits" must {

    // The sequence number has to be the one of the last event in any case. Otherwise new events replace old ones.

    "stop at toSequenceNr, wherever that is in a partition or batch" in {
      val pid = persisted(13)
      (0 to 14).foreach { to =>
        val expected = math.min(to, 13)
        withClue(s"toSequenceNr $to: ") {
          recover(pid, Recovery(toSequenceNr = to.toLong)) shouldBe State(events(1 to expected), expected, 13)
        }
      }
    }

    "replay not more than replayMax events" in {
      val pid = persisted(13)
      (0 to 14).foreach { max =>
        val expected = math.min(max, 13)
        withClue(s"replayMax $max: ") {
          recover(pid, Recovery(replayMax = max.toLong)) shouldBe State(events(1 to expected), expected, 13)
        }
      }
    }

    "replay nothing with Recovery.none, and still go on with the next sequence number" in {
      val pid    = persisted(10)
      val entity = start(pid, Recovery.none)
      stateOf(entity) shouldBe State(Nil, replayed = 0, lastSequenceNr = 10)
      persist(entity, event(11))
      stop(entity)
      recover(pid) shouldBe allReplayed(11)
    }
  }

  "A recovery with a snapshot" must {

    "replay only the events after it, wherever it was taken" in {
      (1 to 11).foreach { at =>
        withClue(s"snapshot at $at: ") {
          val pid   = newPid()
          val first = start(pid)
          persist(first, events(1 to at): _*)
          takeSnapshot(first)
          stop(first)

          val second = start(pid)
          stateOf(second) shouldBe State(events(1 to at), replayed = 0, lastSequenceNr = at.toLong)
          persist(second, events(at + 1 to 13): _*)
          stop(second)

          recover(pid) shouldBe State(events(1 to 13), replayed = 13 - at, lastSequenceNr = 13)
        }
      }
    }

    "use the latest of several snapshots, or an older one when that is wanted" in {
      val pid    = newPid()
      val entity = start(pid)
      (1 to 12).foreach { nr =>
        persist(entity, event(nr.toLong))
        if (nr % 4 == 0) takeSnapshot(entity)
      }
      persist(entity, event(13))
      stop(entity)

      recover(pid) shouldBe State(events(1 to 13), replayed = 1, lastSequenceNr = 13)
      recover(pid, Recovery(SnapshotSelectionCriteria(maxSequenceNr = 11))) shouldBe
        State(events(1 to 13), replayed = 5, lastSequenceNr = 13)
      recover(pid, Recovery(SnapshotSelectionCriteria.None)) shouldBe allReplayed(13)
    }

    "not use a snapshot that is newer than toSequenceNr" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, events(1 to 6): _*)
      takeSnapshot(entity)
      persist(entity, events(7 to 13): _*)
      stop(entity)

      (1 to 13).foreach { to =>
        val replayed = if (to < 6) to else to - 6
        withClue(s"toSequenceNr $to: ") {
          recover(pid, Recovery(toSequenceNr = to.toLong)) shouldBe State(events(1 to to), replayed, 13)
        }
      }
    }
  }
}
