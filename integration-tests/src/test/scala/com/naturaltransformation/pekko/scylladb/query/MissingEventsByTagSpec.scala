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
import com.naturaltransformation.pekko.scylladb.util.TimeUuids
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures}

import org.apache.pekko.persistence.query.{EventEnvelope, NoOffset, Offset, TimeBasedUUID}
import org.apache.pekko.stream.scaladsl.Source

/** A query fails when a missing event is not found in time. It must not skip the event silently. */
class MissingEventsByTagSpec
    extends ScyllaSpec("""
      pekko.persistence.scylladb.events-by-tag {
        gap-timeout = 1s
        max-missing-to-search = 10
      }
    """)
    with TagFixtures {

  private val kinds = List[(String, (String, Offset) => Source[EventEnvelope, Any])](
    "live"    -> ((tag, offset) => queries.eventsByTag(tag, offset)),
    "current" -> ((tag, offset) => queries.currentEventsByTag(tag, offset))
  )

  /** Writes the events with these numbers. Between two numbers there are always 100 milliseconds. */
  private def write(tag: String, pid: String, start: Long, numbers: Long*): Seq[Serialized] =
    numbers.map { number =>
      val event = newEvent(pid, number, Set(tag), offsetAt(start + number * 100))
      writeTagView(tag, number, event)
      event
    }

  kinds.foreach { case (kind, query) =>
    s"A $kind query" must {

      "fail when an event stays missing, and tell which one it is" in {
        val (pid, tag) = (newPid(), newTag())
        val start      = recently
        val stored     = write(tag, pid, start, 1, 2, 5)

        withProbe(query(tag, NoOffset).map(_.sequenceNr)) { probe =>
          probe.request(10).expectNext(1L, 2L)
          val failure = probe.expectError() match {
            case e: MissingTaggedEventException => e
            case other                          => fail("Unexpected failure", other)
          }
          failure.tag shouldBe tag
          failure.missing shouldBe Map(pid -> Set(3L, 4L))
          // The missing events must be between these.
          TimeUuids.ordering.lteq(failure.minOffset, stored(1).timeUuid) shouldBe true
          TimeUuids.ordering.gteq(failure.maxOffset, stored.last.timeUuid) shouldBe true
          failure.getMessage should (include(tag) and include(pid))

          // The documentation recommends to go on from there, when it is no problem to get some events again.
          write(tag, pid, start, 3, 4)
          val again = currentEnvelopes(tag, TimeBasedUUID(failure.minOffset)).map(_.sequenceNr)
          again should contain inOrderElementsOf List(3L, 4L, 5L)
        }
      }

      "fail at once when too many events are missing" in {
        val (pid, tag) = (newPid(), newTag())
        write(tag, pid, recently, 1, 13)
        withProbe(query(tag, NoOffset).map(_.sequenceNr)) { probe =>
          // The failure can overtake the first event.
          val failure = probe.request(10).expectNextOrError() match {
            case Left(e)  => e
            case Right(_) => probe.expectError()
          }
          failure.getMessage shouldBe s"11 missing tagged events for tag [$tag]. Failing without search"
        }
      }

      "search when not more events are missing than allowed" in {
        val (pid, tag) = (newPid(), newTag())
        write(tag, pid, recently, 1, 12)
        withProbe(query(tag, NoOffset).map(_.sequenceNr)) { probe =>
          probe.request(10).expectNext(1L)
          probe.expectError() match {
            case e: MissingTaggedEventException => e.missing shouldBe Map(pid -> (2L to 11L).toSet)
            case other                          => fail("Unexpected failure", other)
          }
        }
      }

      "work when it starts after the missing event" in {
        val (pid, tag) = (newPid(), newTag())
        val stored     = write(tag, pid, recently, 1, 3, 4, 5)
        withProbe(query(tag, TimeBasedUUID(stored(1).timeUuid)).map(_.sequenceNr)) { probe =>
          probe.request(10).expectNext(4L, 5L)
          if (kind == "current") probe.expectComplete()
          else probe.expectNoMessage(200.millis)
        }
      }
    }
  }
}
