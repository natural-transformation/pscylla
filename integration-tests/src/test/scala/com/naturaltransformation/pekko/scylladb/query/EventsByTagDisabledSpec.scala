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

package com.naturaltransformation.pekko.scylladb.query

import scala.concurrent.duration._

import com.naturaltransformation.pekko.scylladb.query.scaladsl.ScyllaReadJournal
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures}

import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.persistence.query.{NoOffset, PersistenceQuery}
import org.apache.pekko.stream.scaladsl.Sink

class EventsByTagDisabledSpec
    extends ScyllaSpec("pekko.persistence.scylladb.events-by-tag.enabled = off")
    with TagFixtures {

  private def tables: Set[String] =
    cql("SELECT table_name FROM system_schema.tables WHERE keyspace_name = ?", keyspace)
      .map(_.getString("table_name"))
      .toSet

  "Queries by tag" must {
    "fail with the reason when they are disabled" in {
      List(queries.currentEventsByTag("tag", NoOffset), queries.eventsByTag("tag", NoOffset)).foreach {
        withProbe(_) { probe =>
          probe.request(1)
          val failure = probe.expectError()
          failure shouldBe an[IllegalStateException]
          failure.getMessage should include("events-by-tag.enabled=off")
        }
      }
    }
  }

  "Persistent actors" must {
    "work without them, also with tagged events" in {
      val pid = newPid()
      persist(start(pid), "1", Tagged("2", Set("tag")), Tagged("3", Set("tag", "other")))
      currentEvents(pid) shouldBe List("1", "2", "3")
      recover(pid).events shouldBe List("1", "2", "3")
      queries.eventsByPersistenceId(pid, 0, 3).map(_.event).runWith(Sink.seq).futureValue shouldBe List("1", "2", "3")
    }
  }

  "The journal" must {
    "not create the tables that are not needed" in {
      tables should contain("messages")
      tables.filter(_.startsWith("tag_")) shouldBe empty
    }
  }

  // This is the last test, because it creates the tables.
  "Older events" must {
    "be found by their tags when that is enabled later, after their persistent actor has started again" in {
      val pid = newPid()
      val old = start(pid)
      persistTagged(old, Set("late"), "1", "2")
      stop(old)

      val other = newSystem("pekko.persistence.scylladb.events-by-tag.enabled = on")
      try {
        val journal = PersistenceQuery(other).readJournalFor[ScyllaReadJournal](ScyllaReadJournal.Identifier)
        journal.initialize().futureValue(timeout(60.seconds)) // creates the tables
        persistTagged(start(pid, in = other), Set("late"), "3")
        tagNumbers("late", pid) shouldBe numbered(1L to 3L)
        journal.currentEventsByTag("late", NoOffset).map(_.event).runWith(Sink.seq).futureValue shouldBe List(
          "1",
          "2",
          "3"
        )
      } finally shutdown(other, duration = 30.seconds)
    }
  }
}
