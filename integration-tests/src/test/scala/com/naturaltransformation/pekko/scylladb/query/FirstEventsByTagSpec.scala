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

import com.naturaltransformation.pekko.scylladb.journal.{Serialized, TimeBucket}
import com.naturaltransformation.pekko.scylladb.query.scaladsl.ScyllaReadJournal
import com.naturaltransformation.pekko.scylladb.{Minute, ScyllaSpec, TagFixtures}

import org.apache.pekko.persistence.query.{NoOffset, PersistenceQuery, TimeBasedUUID}

/**
 * The first event that a query sees of a persistence id can have a higher number than 1. Maybe an earlier event is
 * delayed, or maybe it doesn't exist any more. With new-persistence-id-scan-timeout the query looks for it, but only for
 * some time.
 *
 * Here the number of every event is the same as its sequence number.
 */
class FirstEventsByTagSpec
    extends ScyllaSpec(TagFixtures.Patient + """
      pekko.persistence.scylladb.events-by-tag {
        bucket-size = Minute
        cleanup-old-persistence-ids = 1h
        new-persistence-id-scan-timeout = 60s
      }
    """)
    with TagFixtures {

  private def write(tag: String, events: Serialized*): Unit =
    events.foreach(event => writeTagView(tag, event.sequenceNr, event))

  private def withShortTimeout(test: ScyllaReadJournal => Unit): Unit = {
    val other = anotherNode("pekko.persistence.scylladb.events-by-tag.new-persistence-id-scan-timeout = 700ms")
    try test(PersistenceQuery(other).readJournalFor[ScyllaReadJournal](ScyllaReadJournal.Identifier))
    finally shutdown(other, duration = 30.seconds)
  }

  "A live query" must {

    "wait for the first event of a persistence id, also when it is in the time bucket before" in {
      val (pid, tag) = (newPid(), newTag())
      val bucket     = TimeBucket(System.currentTimeMillis(), Minute).key
      val events     = List(-20000, -10000, 1).zipWithIndex.map { case (time, i) =>
        newEvent(pid, i + 1, Set(tag), offsetAt(bucket + time))
      }
      write(tag, events.last)
      withProbe(queries.eventsByTag(tag, NoOffset).map(_.sequenceNr)) { probe =>
        probe.request(10).expectNoMessage(500.millis)
        write(tag, events(1))
        probe.expectNoMessage(300.millis)
        write(tag, events.head)
        probe.expectNext(1L, 2L, 3L)
      }
    }

    "give up after the timeout, and deliver what is there" in {
      val (pid, tag) = (newPid(), newTag())
      write(tag, newEvent(pid, 3, Set(tag)), newEvent(pid, 4, Set(tag)))
      withShortTimeout { journal =>
        withProbe(journal.eventsByTag(tag, NoOffset).map(_.sequenceNr)) { probe =>
          probe.request(10).expectNext(3L, 4L)
          // From here on the numbers are known, so there can be no gaps.
          val (missing, last) = (newEvent(pid, 5, Set(tag)), newEvent(pid, 6, Set(tag)))
          write(tag, last)
          probe.expectNoMessage(700.millis)
          write(tag, missing)
          probe.expectNext(5L, 6L)
        }
      }
    }

    "not wait for events that are before its offset" in {
      val (p1, p2, tag) = (newPid(), newPid(), newTag())
      val seen          = newEvent(p1, 7, Set(tag))
      write(tag, seen, newEvent(p1, 8, Set(tag)), newEvent(p2, 3, Set(tag)))
      val query = queries.eventsByTag(tag, TimeBasedUUID(seen.timeUuid))
      withProbe(query.map(e => e.persistenceId -> e.sequenceNr)) { probe =>
        // The query has looked at the numbers of these events before it started.
        probe.request(10).expectNext(p1 -> 8L, p2 -> 3L)
      }
    }
  }
}
