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

import com.naturaltransformation.pekko.scylladb.TestEntity.DeleteTo
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, StoredRows, TagFixtures}

import org.apache.pekko.persistence.DeleteMessagesSuccess
import org.apache.pekko.persistence.query.{NoOffset, TimeBasedUUID}

object TagRecoverySpec {

  /** These tests remove tag writes. A running node must not save that they were done, so switch that off. */
  val Config: String = TagFixtures.Patient + "pekko.persistence.scylladb.events-by-tag.scanning-flush-interval = 1h"
}

/**
 * An event is written to the messages table first, and then to the tag_views table. When a node stops in between, the
 * next recovery of the persistence id writes what is missing.
 */
class TagRecoverySpec extends ScyllaSpec(TagRecoverySpec.Config) with StoredRows with TagFixtures {

  "The recovery of a persistent actor" must {

    "write the tags of events that only reached the messages table" in {
      val (pid, a, b) = (newPid(), newTag(), newTag())
      writeMessages(
        List(
          newEvent(pid, 1, Set(a)),
          newEvent(pid, 2, Set(a, b)),
          newEvent(pid, 3, Set.empty),
          newEvent(pid, 4, Set(b))
        )
      )
      currentEventsOfTag(a) shouldBe empty

      val entity = start(pid)
      // The repair is ready before the actor gets its first command.
      tagNumbers(a, pid) shouldBe numbered(List(1, 2))
      tagNumbers(b, pid) shouldBe numbered(List(2, 4))

      persistTagged(entity, Set(a, b), "new")
      tagNumbers(a, pid) shouldBe numbered(List(1, 2, 5))
      tagNumbers(b, pid) shouldBe numbered(List(2, 4, 5))
      currentEventsOfTag(a) shouldBe List(textOf(pid, 1), textOf(pid, 2), "new")
      currentEventsOfTag(b) shouldBe List(textOf(pid, 2), textOf(pid, 4), "new")
    }

    "write all events again when nothing is left of them" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      persistTagged(entity, Set(tag), "a", "b", "c")
      stop(entity)
      loseTagWrites(tag, pid)
      tagNumbers(tag, pid) shouldBe empty

      persistTagged(start(pid), Set(tag), "d")
      tagNumbers(tag, pid) shouldBe numbered(1L to 4L)
      currentEventsOfTag(tag) shouldBe List("a", "b", "c", "d")
    }

    "only write the events that are missing for each tag" in {
      val (pid, a, b, c) = (newPid(), newTag(), newTag(), newTag())
      val entity         = start(pid)
      persistTagged(entity, Set(a, b, c), "1", "2", "3", "4")
      stop(entity)
      // The tags are written independently of each other. So one can be done when others are not.
      loseTagWrites(b, pid, after = 2)
      loseTagWrites(c, pid)

      persistTagged(start(pid), Set(a, b, c), "5")
      List(a, b, c).foreach { tag =>
        tagNumbers(tag, pid) shouldBe numbered(1L to 5L)
        currentEventsOfTag(tag) shouldBe List("1", "2", "3", "4", "5")
      }
    }

    "not store an event twice when only the progress was lost" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      persistTagged(entity, Set(tag), "1", "2", "3")
      stop(entity)
      val offsets = currentEnvelopes(tag).map(_.offset)
      // The node stopped after it wrote the events, but before it saved how far it was.
      loseTagProgress(tag, pid)

      persistTagged(start(pid), Set(tag), "4")
      tagNumbers(tag, pid) shouldBe numbered(1L to 4L)
      currentEnvelopes(tag).map(_.offset).take(3) shouldBe offsets
    }

    // A delete also hides what is written later with an earlier timestamp. Progress has the time of its event.
    "save the progress again when somebody has deleted it" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      persistTagged(entity, Set(tag), "1", "2", "3")
      stop(entity)
      awaitTagProgress(pid, tag, 3)
      cql(s"DELETE FROM $keyspace.tag_write_progress WHERE persistence_id = ?", pid)

      stop(start(pid))
      awaitTagProgress(pid, tag, 3)
      persistTagged(start(pid), Set(tag), "4")
      awaitTagProgress(pid, tag, 4)
      tagNumbers(tag, pid) shouldBe numbered(1L to 4L)
    }

    "keep the offset and the metadata of an event" in {
      val (pid, tag) = (newPid(), newTag())
      val event      = newEvent(pid, 1, Set(tag), offsetAt(System.currentTimeMillis() - 5000), metadata = Some("meta"))
      writeMessages(List(event))
      stop(start(pid))

      val envelopes = currentEnvelopes(tag)
      envelopes.map(_.offset) shouldBe List(TimeBasedUUID(event.timeUuid))
      envelopes.map(_.eventMetadata) shouldBe List(Some("meta"))
    }

    "deliver the repaired events to a query that is running" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      persistTagged(entity, Set(tag), "1", "2")
      stop(entity)
      withProbe(queries.eventsByTag(tag, NoOffset).map(_.event)) { probe =>
        probe.request(10).expectNext("1", "2")
        writeMessages(List(newEvent(pid, 3, Set(tag)), newEvent(pid, 4, Set(tag))))
        probe.expectNoMessage(200.millis)

        persistTagged(start(pid), Set(tag), "5")
        probe.expectNext(textOf(pid, 3), textOf(pid, 4), "5")
      }
    }

    "skip events that have been deleted" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      persistTagged(entity, Set(tag), "1", "2", "3", "4", "5")
      entity ! DeleteTo(3)
      expectMsg(DeleteMessagesSuccess(3))
      stop(entity)
      loseTagWrites(tag, pid)

      persistTagged(start(pid), Set(tag), "6")
      tagNumbers(tag, pid) shouldBe numbered(4L to 6L)
      currentEventsOfTag(tag) shouldBe List("4", "5", "6")
    }

    "work when all events have been deleted" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      persistTagged(entity, Set(tag), "1", "2")
      entity ! DeleteTo(2)
      expectMsg(DeleteMessagesSuccess(2))
      stop(entity)

      // Events are not deleted from the tag_views table. So a query still finds them, and the numbers go on.
      persistTagged(start(pid), Set(tag), "3")
      tagNumbers(tag, pid) shouldBe numbered(1L to 3L)
      currentEventsOfTag(tag) shouldBe List("1", "2", "3")
    }

    "repair the tags of a persistence id that moves to another node" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      persistTagged(entity, Set(tag), "1", "2", "3")
      stop(entity)
      loseTagWrites(tag, pid, after = 1)

      val other = anotherNode()
      try {
        val moved = start(pid, in = other)
        tagNumbers(tag, pid) shouldBe numbered(1L to 3L)
        persistTagged(moved, Set(tag), "4")
        tagNumbers(tag, pid) shouldBe numbered(1L to 4L)
      } finally shutdown(other, duration = 30.seconds)
    }
  }
}
