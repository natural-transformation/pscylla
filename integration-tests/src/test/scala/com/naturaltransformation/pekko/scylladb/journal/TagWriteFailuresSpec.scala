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

import com.naturaltransformation.pekko.scylladb.TestEntity.Persist
import com.naturaltransformation.pekko.scylladb.schema.JournalSchema
import com.naturaltransformation.pekko.scylladb.{PluginSettings, ScyllaSpec, TagFixtures}

import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.testkit.EventFilter

/** What happens when the tables for tags can't be written for a while, although the messages table can. */
class TagWriteFailuresSpec
    extends ScyllaSpec("""
      pekko.persistence.scylladb.events-by-tag {
        tag-write-timeout = 3s
        scanning-flush-interval = 200ms
        flush-interval = 50ms
      }
    """)
    with TagFixtures {

  private lazy val schema = new JournalSchema(PluginSettings(system))

  /** The database refuses all writes to a table that doesn't exist. The table is empty when it is back. */
  private def without(table: String, create: String)(test: => Unit): Unit = {
    cql(s"DROP TABLE $keyspace.$table")
    try test
    finally cql(create)
  }

  "An event whose tags can't be written" must {

    "stop its actor, and get its tags in the next recovery" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      val other      = start(newPid())
      without("tag_views", schema.createTagViews) {
        watch(entity)
        entity ! Persist(List(Tagged("1", Set(tag)), Tagged("never persisted", Set(tag))))
        // Events without tags are not affected.
        persist(other, "untagged")
        expectTerminated(entity, 60.seconds)
      }
      currentEvents(pid) shouldBe List("1")

      persistTagged(start(pid), Set(tag), "2")
      tagNumbers(tag, pid) shouldBe numbered(1L to 2L)
      currentEventsOfTag(tag) shouldBe List("1", "2")
    }
  }

  "A tag whose progress could not be saved" must {

    "still get the right numbers after the next recovery" in {
      val (pid, other, a, b) = (newPid(), newPid(), newTag(), newTag())
      val entity             = start(pid)
      val otherEntity        = start(other)
      without("tag_write_progress", schema.createTagWriteProgress) {
        // The event is in the tag_views table, so the actor goes on.
        EventFilter.warning(pattern = "Tag progress write has failed.*", occurrences = 1).intercept {
          persistTagged(entity, Set(a), "1")
        }
      }
      // The progress of this tag is saved.
      persistTagged(entity, Set(b), "2")
      // Positions of the tag_scanning table that are saved in the meantime are saved before this one.
      persist(otherEntity, "untagged")
      eventually(scannedTo(other) shouldBe Some(1))
      stop(entity)

      persistTagged(start(pid), Set(a, b), "3")
      tagNumbers(a, pid) shouldBe numbered(List(1, 3))
      tagNumbers(b, pid) shouldBe numbered(List(2, 3))
      currentEventsOfTag(a) shouldBe List("1", "3")
    }
  }
}
