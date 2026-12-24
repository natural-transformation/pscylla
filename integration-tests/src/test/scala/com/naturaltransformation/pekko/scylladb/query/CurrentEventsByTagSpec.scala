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

import com.naturaltransformation.pekko.scylladb.TestEntity.{PersistAll, PersistAsync, Persisted}
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures}

import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.persistence.query.{NoOffset, TimeBasedUUID}

class CurrentEventsByTagSpec extends ScyllaSpec(TagFixtures.Patient) with TagFixtures {

  "A query for the current events of a tag" must {

    "deliver only the events with that tag" in {
      val (pid, a, b) = (newPid(), newTag(), newTag())
      persist(start(pid), "none", Tagged("a", Set(a)), Tagged("b", Set(b)), Tagged("both", Set(a, b)))

      currentEventsOfTag(a) shouldBe List("a", "both")
      currentEventsOfTag(b) shouldBe List("b", "both")
    }

    "complete when there are no events" in {
      currentEventsOfTag(newTag()) shouldBe empty
    }

    "tell which event it is, and when it was written" in {
      val (pid, tag) = (newPid(), newTag())
      val before     = System.currentTimeMillis()
      persist(start(pid), "untagged", Tagged("tagged", Set(tag)))
      val after = System.currentTimeMillis()

      val envelopes = currentEnvelopes(tag)
      envelopes.map(e => (e.persistenceId, e.sequenceNr, e.event, e.eventMetadata)) shouldBe
        List((pid, 2, "tagged", None))
      val envelope = envelopes.head
      envelope.timestamp should (be >= before and be <= after)
      envelope.offset match {
        case offset: TimeBasedUUID => queries.timestampFrom(offset) shouldBe envelope.timestamp
        case other                 => fail(s"Unexpected offset $other")
      }
    }

    "deliver the metadata of events" in {
      val (pid, tag) = (newPid(), newTag())
      writeTagView(tag, 1, newEvent(pid, 1, Set(tag), metadata = Some("some metadata")))
      writeTagView(tag, 2, newEvent(pid, 2, Set(tag)))
      currentEnvelopes(tag).map(_.eventMetadata) shouldBe List(Some("some metadata"), None)
    }

    "deliver the events of several persistence ids in the order in which they were written" in {
      val tag      = newTag()
      val entities = Vector.fill(4)(start(newPid()))
      val events   = (1 to 24).map(n => s"event-$n")
      events.zipWithIndex.foreach { case (event, i) => persistTagged(entities(i % entities.size), Set(tag), event) }
      currentEventsOfTag(tag) shouldBe events
    }

    "find all events that are persisted together, each with its own tags" in {
      val (pid, a, b) = (newPid(), newTag(), newTag())
      val entity      = start(pid)
      entity ! PersistAll(
        List(Tagged("1", Set(a)), "2", Tagged("3", Set(b)), Tagged("4", Set(a, b)), Tagged("5", Set(a)))
      )
      expectMsg(Persisted)
      // More than the size of a batch
      val many = (1 to 400).map(n => s"async-$n")
      entity ! PersistAsync(many.map(Tagged(_, Set(a))))
      expectMsg(60.seconds, Persisted)

      currentEventsOfTag(a) shouldBe List("1", "4", "5") ++ many
      currentEventsOfTag(b) shouldBe List("3", "4")
    }

    "find an event by each of its tags, when it has many" in {
      val tags = List.fill(12)(newTag())
      persistTagged(start(newPid()), tags.toSet, "event")
      tags.foreach(tag => currentEventsOfTag(tag) shouldBe List("event"))
    }

    "not deliver events that are persisted after the start of the query" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      persistTagged(entity, Set(tag), "1", "2", "3")
      withProbe(queries.currentEventsByTag(tag, NoOffset).map(_.event)) { probe =>
        probe.request(1).expectNext("1")
        persistTagged(entity, Set(tag), "4")
        probe.request(10).expectNext("2", "3").expectComplete()
      }
    }
  }
}
