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

package com.naturaltransformation.pscylla.query

import scala.concurrent.duration._

import com.naturaltransformation.pscylla.{ScyllaSpec, TagFixtures}

import org.apache.pekko.persistence.query.{NoOffset, TimeBasedUUID}
import org.apache.pekko.stream.scaladsl.Sink

/**
 * A persistence id moves from node A to node B. The clock of A is ahead, by less than the eventual-consistency-delay. So
 * the offsets of the events are not in the order of their numbers.
 */
class EventsByTagClocksSpec
    extends ScyllaSpec(
      TagFixtures.startingFrom(hoursAgo = 5) +
        "pekko.persistence.scylladb.events-by-tag.eventual-consistency-delay = 3s"
    )
    with TagFixtures {

  "A query without an offset" must {
    // Also when the application replays all events long after that.
    "deliver the first event before the second one" in {
      List(60.seconds, 3.hours).foreach { ago =>
        withClue(s"$ago ago: ") {
          val (p, tag) = (newPid(), newTag())
          val start    = recently - ago.toMillis
          writeTagViews(
            tag,
            newEvent(p, 1, Set(tag), offsetAt(start + 1000)) -> 1, // written by A
            newEvent(p, 2, Set(tag), offsetAt(start))        -> 2, // written by B
            newEvent(p, 3, Set(tag), offsetAt(start + 2000)) -> 3
          )
          currentEnvelopes(tag).map(_.sequenceNr) shouldBe List(1, 2, 3)
        }
      }
    }
  }

  "An application that goes on from the offset of the last event" must {
    "get all other events" in {
      val (p, q, tag) = (newPid(), newPid(), newTag())
      val start       = recently
      writeTagViews(
        tag,
        newEvent(p, 1, Set(tag), offsetAt(start))        -> 1,
        newEvent(p, 2, Set(tag), offsetAt(start + 1000)) -> 2, // written by A
        newEvent(p, 3, Set(tag), offsetAt(start + 500))  -> 3, // written by B
        newEvent(q, 1, Set(tag), offsetAt(start + 600))  -> 1,
        newEvent(q, 2, Set(tag), offsetAt(start + 700))  -> 2,
        newEvent(p, 4, Set(tag), offsetAt(start + 3000)) -> 4
      )
      val all = List(p -> 1L, p -> 2L, p -> 3L, q -> 1L, q -> 2L, p -> 4L)
      currentEnvelopes(tag).map(e => e.persistenceId -> e.sequenceNr) shouldBe all

      // It can stop after any of them. It may get events twice then, but it must not miss any.
      (1 to 5).foreach { count =>
        withClue(s"after $count events: ") {
          val first = queries.eventsByTag(tag, NoOffset).take(count.toLong).runWith(Sink.seq).futureValue
          val rest  = currentEnvelopes(tag, first.last.offset)
          (first ++ rest).map(e => e.persistenceId -> e.sequenceNr) should contain allElementsOf all
        }
      }
    }
  }

  "A query with an offset" must {
    "keep both events when the clocks differed in a past time bucket" in {
      val (p, tag) = (newPid(), newTag())
      val start    = recently - 3.hours.toMillis
      val saved    = offsetAt(start)
      writeTagViews(
        tag,
        newEvent(p, 15, Set(tag), saved)                  -> 6,
        newEvent(p, 17, Set(tag), offsetAt(start + 1000)) -> 7, // written by A
        newEvent(p, 20, Set(tag), offsetAt(start + 500))  -> 8, // written by B
        newEvent(p, 21, Set(tag), offsetAt(start + 2000)) -> 9
      )
      currentEnvelopes(tag, TimeBasedUUID(saved)).map(_.sequenceNr) shouldBe List(17, 20, 21)
    }

    "deliver an event of A that has a higher offset than the next one of B" in {
      val (p, tag) = (newPid(), newTag())
      val now      = System.currentTimeMillis()
      // There were events before these. So the query has to look up the first number after its offset.
      writeTagView(tag, 7, newEvent(p, 7, Set(tag), offsetAt(now + 1500)))
      writeTagView(tag, 8, newEvent(p, 8, Set(tag), offsetAt(now - 100)))
      withProbe(queries.eventsByTag(tag, TimeBasedUUID(offsetAt(now - 2000))).map(_.sequenceNr)) { probe =>
        probe.request(10).expectNext(30.seconds, 7L)
        probe.expectNext(8L)
      }
    }
  }
}
