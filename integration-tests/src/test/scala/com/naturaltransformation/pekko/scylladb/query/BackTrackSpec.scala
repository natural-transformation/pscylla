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

import com.naturaltransformation.pekko.scylladb.journal.Serialized
import com.naturaltransformation.pekko.scylladb.query.scaladsl.ScyllaReadJournal
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures}

import org.apache.pekko.persistence.query.{NoOffset, PersistenceQuery, TimeBasedUUID}

/**
 * Events can be written after a live query has passed their offset. When no other event of the same persistence id
 * follows, only looking back finds them.
 *
 * Here the number of every event is the same as its sequence number.
 */
class BackTrackSpec
    extends ScyllaSpec(TagFixtures.Patient + """
      pekko.persistence.scylladb.events-by-tag.back-track.interval = 200ms
    """)
    with TagFixtures {

  private def text(event: Serialized): String = textOf(event.persistenceId, event.sequenceNr)

  private def write(tag: String, events: Serialized*): Unit =
    writeTagViews(tag, events.map(event => event -> event.sequenceNr): _*)

  /** Events of a tag. The first number is the sequence number, and the second one the time in milliseconds. */
  private def eventsAt(tag: String, start: Long)(events: (String, Long, Long)*): Seq[Serialized] =
    events.map { case (pid, sequenceNr, time) => newEvent(pid, sequenceNr, Set(tag), offsetAt(start + time)) }

  "A live query" must {

    "find a delayed event when no other event of its persistence id follows" in {
      val (p1, p2, tag) = (newPid(), newPid(), newTag())
      val events        = eventsAt(tag, recently)((p1, 1, 0), (p2, 1, 2000), (p1, 2, 1000), (p1, 3, 1500))
      write(tag, events.take(2): _*)
      withProbe(queries.eventsByTag(tag, NoOffset).map(_.event)) { probe =>
        probe.request(10).expectNextN(events.take(2).map(text))
        write(tag, events.drop(2): _*)
        probe.expectNextN(events.drop(2).map(text))

        // And then it goes on normally.
        val later = eventsAt(tag, recently)((p1, 4, 9000), (p2, 2, 9100))
        write(tag, later: _*)
        probe.expectNextN(later.map(text)).expectNoMessage(300.millis)
      }
    }

    "find all delayed events of a new persistence id, also when the first one comes last" in {
      val (known, delayed, tag) = (newPid(), newPid(), newTag())
      val events                = eventsAt(tag, recently)((known, 1, 5000), (delayed, 1, 1000), (delayed, 2, 1100))
      write(tag, events.head)
      withProbe(queries.eventsByTag(tag, NoOffset).map(_.event)) { probe =>
        probe.request(10).expectNext(text(events.head))
        write(tag, events(2))
        // The first event must be somewhere.
        probe.expectNoMessage(300.millis)
        write(tag, events(1))
        probe.expectNextN(events.tail.map(text))
      }
    }

    "deliver delayed events of several persistence ids in the order of their offsets" in {
      val (known, a, b, c, tag) = (newPid(), newPid(), newPid(), newPid(), newTag())
      val start                 = recently
      val first                 = eventsAt(tag, start)((known, 1, 5000), (a, 1, 0))
      val delayed               =
        eventsAt(tag, start)((b, 1, 1000), (c, 1, 1001), (a, 2, 1002), (b, 2, 1003), (c, 2, 1004))
      write(tag, first: _*)
      withProbe(queries.eventsByTag(tag, NoOffset).map(_.event)) { probe =>
        probe.request(10).expectNextN(first.reverse.map(text))
        write(tag, delayed: _*)
        probe.expectNextN(delayed.map(text))
      }
    }

    "deliver every event once when downstream is slow" in {
      val (p1, p2, tag) = (newPid(), newPid(), newTag())
      val start         = recently
      val regular       = eventsAt(tag, start)((1 to 30).map(n => (p1, n.toLong, n * 100L)): _*)
      // They are before the first events of the other persistence id, so the query is always after them.
      val delayed = eventsAt(tag, start)((1 to 5).map(n => (p2, n.toLong, n * 10L)): _*)
      write(tag, regular: _*)
      withProbe(queries.eventsByTag(tag, NoOffset)) { probe =>
        val before = probe.request(3).expectNextN(3)
        write(tag, delayed: _*)
        probe.expectNoMessage(300.millis)
        val after = (1 to 32).map { _ =>
          val next = probe.requestNext()
          if (next.persistenceId == p2) probe.expectNoMessage(100.millis)
          next
        }
        (before ++ after).groupMap(_.persistenceId)(_.sequenceNr) shouldBe Map(p1 -> (1 to 30), p2 -> (1 to 5))
        probe.request(1).expectNoMessage(300.millis)
      }
    }

    "not deliver delayed events with an offset before its own start" in {
      val (p1, p2, tag) = (newPid(), newPid(), newTag())
      val events        = eventsAt(tag, recently)((p1, 1, 2000), (p1, 2, 4000), (p2, 1, 1000), (p2, 2, 3000))
      write(tag, events.take(2): _*)
      withProbe(queries.eventsByTag(tag, TimeBasedUUID(events.head.timeUuid)).map(_.event)) { probe =>
        probe.request(10).expectNext(text(events(1)))
        write(tag, events.drop(2): _*)
        // The query can't know that there is an event before this one.
        probe.expectNext(text(events(3))).expectNoMessage(300.millis)
      }
    }

    "look further back from time to time" in {
      val (p1, p2, tag) = (newPid(), newPid(), newTag())
      val events        = eventsAt(tag, recently)((p1, 1, 9000), (p2, 1, 1000))
      val other         = anotherNode("""
        pekko.persistence.scylladb.events-by-tag.back-track {
          period = 1s
          long-interval = 2s
          long-period = max
        }
      """)
      try {
        write(tag, events.head)
        val journal = PersistenceQuery(other).readJournalFor[ScyllaReadJournal](ScyllaReadJournal.Identifier)
        withProbe(journal.eventsByTag(tag, NoOffset).map(_.event)) { probe =>
          probe.request(10).expectNext(text(events.head))
          write(tag, events(1))
          probe.expectNext(text(events(1)))
        }
      } finally shutdown(other, duration = 30.seconds)
    }
  }
}
