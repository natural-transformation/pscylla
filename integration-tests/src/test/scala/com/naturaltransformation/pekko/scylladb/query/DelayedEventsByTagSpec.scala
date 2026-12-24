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
import com.naturaltransformation.pekko.scylladb.{Minute, ScyllaSpec, TagFixtures}

import org.apache.pekko.persistence.query.{EventEnvelope, NoOffset, Offset}
import org.apache.pekko.stream.scaladsl.Source

/**
 * The numbers within a tag show that an event is missing, when a later one of the same persistence id is there. A query
 * must wait for it.
 *
 * Here the number of every event is the same as its sequence number.
 */
class DelayedEventsByTagSpec
    extends ScyllaSpec(TagFixtures.Patient + """
      pekko.persistence.scylladb.events-by-tag {
        bucket-size = Minute
        cleanup-old-persistence-ids = 1h
        # Another way to find delayed events. It has tests of its own.
        back-track {
          interval = off
          long-interval = off
        }
      }
    """)
    with TagFixtures {

  private def write(tag: String, events: Serialized*): Unit =
    events.foreach(event => writeTagView(tag, event.sequenceNr, event))

  private def text(event: Serialized): String = textOf(event.persistenceId, event.sequenceNr)

  /** Events of a tag. The first number is the sequence number, and the second one the time in milliseconds. */
  private def eventsAt(tag: String, start: Long)(events: (String, Long, Long)*): Seq[Serialized] =
    events.map { case (pid, sequenceNr, time) => newEvent(pid, sequenceNr, Set(tag), offsetAt(start + time)) }

  private val kinds = List[(String, (String, Offset) => Source[EventEnvelope, Any])](
    "live"    -> ((tag, offset) => queries.eventsByTag(tag, offset)),
    "current" -> ((tag, offset) => queries.currentEventsByTag(tag, offset))
  )

  kinds.foreach { case (kind, query) =>
    s"A $kind query" must {

      "hold back an event until the one before it is there" in {
        val (p1, p2, tag) = (newPid(), newPid(), newTag())
        val events        = eventsAt(tag, recently)((p1, 1, 0), (p1, 2, 100), (p2, 1, 200), (p1, 3, 300), (p1, 4, 400))
        val missing       = events(3)
        write(tag, events.filterNot(_ == missing): _*)

        withProbe(query(tag, NoOffset).map(_.event)) { probe =>
          probe.request(10).expectNextN(events.take(3).map(text)).expectNoMessage(300.millis)
          write(tag, missing)
          probe.expectNextN(events.drop(3).map(text))
          if (kind == "current") probe.expectComplete()
        }
      }

      "find several missing events of several persistence ids, in whatever order they arrive" in {
        val (p1, p2, tag) = (newPid(), newPid(), newTag())
        val events        = eventsAt(tag, recently)(
          (p1, 1, 0),
          (p2, 1, 100),
          (p1, 2, 200),
          (p1, 3, 300),
          (p2, 2, 400),
          (p2, 3, 500),
          (p1, 4, 600),
          (p1, 5, 700)
        )
        val missing = List(events(2), events(3), events(4))
        write(tag, events.filterNot(missing.contains): _*)

        withProbe(query(tag, NoOffset)) { probe =>
          probe.request(20)
          probe.expectNextN(2).map(_.event) shouldBe events.take(2).map(text)
          probe.expectNoMessage(200.millis)
          missing.reverse.foreach { event =>
            write(tag, event)
            expectNoMessage(200.millis) // time to look for them, when not all of them are there
          }
          val others = probe.expectNextN(6)
          others.groupMap(_.persistenceId)(_.sequenceNr) shouldBe Map(p1 -> List(2, 3, 4, 5), p2 -> List(2, 3))
          if (kind == "current") probe.expectComplete()
          else probe.expectNoMessage(200.millis)
        }
      }

      "find a missing event in the time bucket before" in {
        val (pid, tag) = (newPid(), newTag())
        val bucket     = TimeBucket(System.currentTimeMillis(), Minute).key
        val events     = eventsAt(tag, bucket)((pid, 1, -30000), (pid, 2, -10000), (pid, 3, -5000), (pid, 4, 1))
        write(tag, events.head, events.last)

        withProbe(query(tag, NoOffset).map(_.event)) { probe =>
          probe.request(10).expectNext(text(events.head)).expectNoMessage(300.millis)
          write(tag, events(1))
          probe.expectNoMessage(300.millis)
          write(tag, events(2))
          probe.expectNextN(events.tail.map(text))
        }
      }
    }
  }

  "A live query" must {

    "go on normally after it has found a missing event" in {
      val (p1, p2, tag) = (newPid(), newPid(), newTag())
      val events        = eventsAt(tag, recently)((p1, 1, 0), (p1, 2, 100), (p1, 3, 200), (p2, 1, 300))
      write(tag, events.filterNot(_ == events(1)): _*)

      withProbe(queries.eventsByTag(tag, NoOffset).map(_.event)) { probe =>
        probe.request(10).expectNext(text(events.head)).expectNoMessage(300.millis)
        write(tag, events(1))
        probe.expectNextN(events.tail.map(text))

        // The query may be in the next time bucket now. So these events have the current time.
        val next = newEvent(p2, 2, Set(tag))
        write(tag, next)
        probe.expectNext(text(next))
        val missing = newEvent(p1, 4, Set(tag))
        val last    = newEvent(p1, 5, Set(tag))
        write(tag, last)
        probe.expectNoMessage(700.millis)
        write(tag, missing)
        probe.expectNext(text(missing), text(last))
      }
    }

    "find a missing event with a lower offset than the event before it" in {
      // The actor has moved to a node whose clock is a bit behind.
      val (pid, tag) = (newPid(), newTag())
      val events     = eventsAt(tag, recently)((pid, 1, 0), (pid, 2, 1000), (pid, 3, 900), (pid, 4, 2000))
      write(tag, events(0), events(1), events(3))

      withProbe(queries.eventsByTag(tag, NoOffset).map(_.event)) { probe =>
        probe.request(10).expectNextN(events.take(2).map(text)).expectNoMessage(300.millis)
        write(tag, events(2))
        probe.expectNextN(events.drop(2).map(text))
      }
    }

    "keep the order of the numbers when an event has a lower offset than the event before it" in {
      // The same, but all events are there from the start. So the query finds the third event before the second one.
      val (pid, tag) = (newPid(), newTag())
      val events     = eventsAt(tag, recently)((pid, 1, 0), (pid, 2, 1000), (pid, 3, 900), (pid, 4, 2000))
      write(tag, events: _*)

      withProbe(queries.eventsByTag(tag, NoOffset).map(_.event)) { probe =>
        probe.request(10).expectNextN(events.map(text)).expectNoMessage(200.millis)
      }
    }

    "only search when downstream wants more events, and still deliver all of them" in {
      val (pid, tag) = (newPid(), newTag())
      val events     = eventsAt(tag, recently)((pid, 1, 0), (pid, 2, 100), (pid, 3, 200), (pid, 4, 300))
      write(tag, events(0), events(3))

      withProbe(queries.eventsByTag(tag, NoOffset).map(_.event)) { probe =>
        probe.requestNext() shouldBe text(events.head)
        probe.expectNoMessage(300.millis)
        write(tag, events(1), events(2))
        events.tail.foreach { event =>
          probe.requestNext() shouldBe text(event)
          probe.expectNoMessage(100.millis)
        }
      }
    }
  }
}
