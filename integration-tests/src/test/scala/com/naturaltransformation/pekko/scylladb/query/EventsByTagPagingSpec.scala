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

import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures}

import org.apache.pekko.persistence.query.NoOffset

/** A page has 5000 rows by default. Small pages show the same problems with only a few events. */
class EventsByTagPagingSpec
    extends ScyllaSpec(TagFixtures.Patient + """
      datastax-java-driver.profiles.pekko-persistence-scylladb-profile.basic.request.page-size = 3
      pekko.persistence.scylladb.events-by-tag.back-track.interval = 200ms
      # Don't save that tag writes are done, because a test removes some of them.
      pekko.persistence.scylladb.events-by-tag.scanning-flush-interval = 1h
    """)
    with TagFixtures {

  "Queries for the events of a tag" must {

    "read all pages" in {
      val tag      = newTag()
      val entities = Vector.fill(3)(start(newPid()))
      val events   = 1 to 40
      events.foreach(n => persistTagged(entities(n % entities.size), Set(tag), n))

      currentEventsOfTag(tag) shouldBe events
      withProbe(queries.eventsByTag(tag, NoOffset).map(_.event)) { probe =>
        probe.request(100).expectNextN(events)
        persistTagged(entities.head, Set(tag), 41 to 50: _*)
        probe.expectNextN(41 to 50)
      }
    }

    "go on from an offset on any page" in {
      val (pid, tag) = (newPid(), newTag())
      persistTagged(start(pid), Set(tag), 1 to 14: _*)
      val offsets = currentEnvelopes(tag).map(_.offset)
      offsets.zipWithIndex.foreach { case (offset, i) =>
        currentEnvelopes(tag, offset).map(_.event) shouldBe (i + 2 to 14)
      }
    }

    "not lose events when downstream is slow, and more events are persisted" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      persistTagged(entity, Set(tag), 1 to 10: _*)
      withProbe(queries.eventsByTag(tag, NoOffset).map(_.event)) { probe =>
        (1 to 10).foreach { n =>
          probe.requestNext() shouldBe n
          persistTagged(entity, Set(tag), 10 + n)
        }
        (11 to 20).foreach(n => probe.requestNext() shouldBe n)
      }
    }

    "find a missing event that is on a later page" in {
      val (pid, other, tag) = (newPid(), newPid(), newTag())
      val time              = recently
      val missing           = newEvent(pid, 2, Set(tag), offsetAt(time + 500))
      writeTagView(tag, 1, newEvent(pid, 1, Set(tag), offsetAt(time)))
      writeTagView(tag, 3, newEvent(pid, 3, Set(tag), offsetAt(time + 900)))
      (1 to 20).foreach(n => writeTagView(tag, n, newEvent(other, n, Set(tag), offsetAt(time + n * 40))))

      withProbe(queries.eventsByTag(tag, NoOffset).map(e => e.persistenceId -> e.sequenceNr)) { probe =>
        probe.request(100).expectNext(pid -> 1L)
        probe.expectNextN((1L to 20L).map(other -> _)).expectNoMessage(200.millis)
        writeTagView(tag, 2, missing)
        probe.expectNext(pid -> 2L, pid -> 3L)
      }
    }

    "find a delayed event that is on a later page" in {
      val (pid, other, tag) = (newPid(), newPid(), newTag())
      val time              = recently
      (1 to 20).foreach(n => writeTagView(tag, n, newEvent(other, n, Set(tag), offsetAt(time + n * 40))))

      withProbe(queries.eventsByTag(tag, NoOffset).map(e => e.persistenceId -> e.sequenceNr)) { probe =>
        probe.request(100).expectNextN((1L to 20L).map(other -> _))
        // The query is already after this one, and no other event of its persistence id follows.
        writeTagView(tag, 1, newEvent(pid, 1, Set(tag), offsetAt(time + 700)))
        probe.expectNext(pid -> 1L)
      }
    }
  }

  "The recovery of a persistent actor" must {

    "go on with the numbers of all its tags, when they are on several pages" in {
      val (pid, tags) = (newPid(), List.fill(10)(newTag()))
      val entity      = start(pid)
      persistTagged(entity, tags.toSet, "1", "2")
      stop(entity)

      persistTagged(start(pid), tags.toSet, "3")
      tags.foreach { tag =>
        tagNumbers(tag, pid) shouldBe numbered(1L to 3L)
        currentEventsOfTag(tag) shouldBe List("1", "2", "3")
      }
    }

    "repair missing events that are on several pages" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      persistTagged(entity, Set(tag), 1 to 20: _*)
      stop(entity)
      loseTagWrites(tag, pid, after = 4)

      persistTagged(start(pid), Set(tag), 21)
      tagNumbers(tag, pid) shouldBe numbered(1L to 21L)
      currentEventsOfTag(tag) shouldBe (1 to 21)
    }
  }
}
