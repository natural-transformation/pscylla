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

/** Deleting tagged events with the cleanup tool, and deleting everything. */
class CleanupTaggedEventsSpec
    extends ScyllaSpec("pekko.persistence.scylladb.events-by-tag.scanning-flush-interval = 200ms")
    with StoredRows {

  private lazy val cleanup = newCleanup()

  /** 3 events with both tags, and 2 with only the second one. */
  private def newEntity(tag1: String, tag2: String): String = {
    val pid = newPid()
    withEntity(pid) { entity =>
      persist(entity, tagged(1, 3, tag1, tag2): _*)
      takeSnapshot(entity)
      persist(entity, tagged(4, 5, tag2): _*)
    }
    awaitTagProgress(pid, tag1, 3)
    awaitTagProgress(pid, tag2, 5)
    awaitScanning(pid, 5)
    pid
  }

  /** The journal writes this row last. It must not come after a delete here. */
  private def awaitScanning(pid: String, sequenceNr: Long): Unit =
    eventually(stored(pid).getOrElse("tag_scanning", Nil).mkString should include(s"sequence_nr:$sequenceNr"))

  "deleteAllTaggedEvents" must {

    "delete the events of a persistence id from all of its tags, but not from the journal" in {
      val (tag1, tag2) = (newTag(), newTag())
      val pid          = newEntity(tag1, tag2)
      val other        = newEntity(tag1, tag2)
      taggedEvents(pid, tag2) shouldBe (1 to 5).map(n => n -> n)

      cleanup.deleteAllTaggedEvents(pid).futureValue

      taggedEvents(pid, tag1) shouldBe Nil
      taggedEvents(pid, tag2) shouldBe Nil
      stored(pid).keySet shouldBe Set("messages", "all_persistence_ids", "snapshots")
      storedSequenceNrs(pid) shouldBe (1 to 5)

      taggedEvents(other, tag1) should have size 3
      currentEventsOfTag(tag1) shouldBe List("e-1", "e-2", "e-3")
      currentEventsOfTag(tag2) should have size 5
    }

    "not be final, because the next recovery writes them again" in {
      val (tag1, tag2) = (newTag(), newTag())
      val pid          = newEntity(tag1, tag2)
      cleanup.deleteAllTaggedEvents(pid).futureValue

      withEntity(pid)(persist(_, tagged(6, 6, tag1): _*))
      taggedEvents(pid, tag1) shouldBe List(1 -> 1, 2 -> 2, 3 -> 3, 6 -> 4)
      taggedEvents(pid, tag2) shouldBe (1 to 5).map(n => n -> n)
    }

    "do that for all persistence ids in a list, and for no others" in {
      val (tag1, tag2) = (newTag(), newTag())
      val pids         = List.fill(3)(newEntity(tag1, tag2))
      val other        = newEntity(tag1, tag2)
      cleanup.deleteAllTaggedEvents(pids).futureValue
      pids.foreach(pid => stored(pid).keySet should contain noElementsOf Set("tag_views", "tag_write_progress"))
      taggedEvents(other, tag2) should have size 5
    }
  }

  "deleteAll" must {

    "leave nothing behind when the persistence ids are never used again" in {
      val (tag1, tag2) = (newTag(), newTag())
      val pids         = List.fill(3)(newEntity(tag1, tag2))
      val other        = newEntity(tag1, tag2)
      cleanup.deleteAll(pids, neverUsePersistenceIdAgain = true).futureValue

      pids.foreach(pid => stored(pid) shouldBe Map.empty)
      stored(other).keySet should contain allOf ("messages", "tag_views", "snapshots", "all_persistence_ids")
    }

    "leave nothing behind when the events have no tags" in {
      val pid = newPid()
      withEntity(pid)(persist(_, "a", "b"))
      awaitScanning(pid, 2)
      cleanup.deleteAll(pid, neverUsePersistenceIdAgain = true).futureValue
      stored(pid) shouldBe Map.empty
    }

    "also delete what was written before the optional features were switched off" in {
      val pid             = newEntity(newTag(), newTag())
      val withoutFeatures = newSystem("""
        pekko.persistence.scylladb {
          events-by-tag.enabled = off
          journal.support-all-persistence-ids = off
        }
      """)
      try newCleanup(in = withoutFeatures).deleteAll(pid, neverUsePersistenceIdAgain = true).futureValue
      finally shutdown(withoutFeatures)
      stored(pid) shouldBe Map.empty
    }

    "keep what is needed to go on with the next sequence number" in {
      val (tag1, tag2) = (newTag(), newTag())
      val pid          = newEntity(tag1, tag2)
      cleanup.deleteAll(pid, neverUsePersistenceIdAgain = false).futureValue

      withEntity(pid) { entity =>
        stateOf(entity) shouldBe TestEntity.State(Nil, replayed = 0, lastSequenceNr = 5)
        persist(entity, tagged(6, 6, tag1): _*)
      }
      // Queries that are running would drop an event with a number that they have seen before.
      taggedEvents(pid, tag1) shouldBe List(6 -> 4)
      currentEventsOfTag(tag1) shouldBe List("e-6")
    }
  }
}
