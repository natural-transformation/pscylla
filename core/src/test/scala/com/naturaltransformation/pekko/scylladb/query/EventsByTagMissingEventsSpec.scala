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

import com.datastax.oss.driver.api.core.uuid.Uuids

import org.apache.pekko.NotUsed
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.stream.testkit.TestSubscriber

/** Events that are missing. The query notices that when it sees a later event of the same persistence id. */
class EventsByTagMissingEventsSpec extends EventsByTagFixture("EventsByTagMissingEventsSpec") {

  /** A time in a bucket of the past. */
  private def at(seconds: Double): Long = bucketsAgo(3) + (seconds * 1000).toLong

  private type Query = (FakeTagViews, String) => Source[Event, NotUsed]
  private type Probe = TestSubscriber.Probe[Event]

  private val currentQuery: Query = (views, overrides) => current(views, overrides = overrides)
  private val liveQuery: Query    = (views, overrides) => live(views, overrides = overrides)

  "A query for current events" must {
    behave like findingMissingEvents(currentQuery, _.expectComplete())
  }

  "A live query" must {
    behave like findingMissingEvents(
      liveQuery,
      { events =>
        events.expectNoMessage(50.millis)
        events.cancel()
      }
    )
  }

  /** @param finish checks that there are no more events */
  private def findingMissingEvents(query: Query, finish: Probe => Unit): Unit = {

    "wait for a missing event" in {
      val views = newTable()
      views.add(event("p", 1, at(1)), event("p", 2, at(2)), event("q", 1, at(3)))
      // The query can't deliver number 4 before number 3. Later events of other persistence ids have to wait too.
      views.add(event("p", 4, at(5)), event("q", 2, at(6)))
      val events = probe(query(views, "")).expectNext("p" -> 1L, "p" -> 2L, "q" -> 1L)
      events.expectNoMessage(100.millis)
      views.add(event("p", 3, at(4)))
      events.expectNext("p" -> 3L, "p" -> 4L, "q" -> 2L)
      finish(events)
    }

    "find a missing event in the previous time bucket" in {
      val views = newTable()
      views.add(event("p", 1, bucketsAgo(5)), event("p", 3, bucketsAgo(3)))
      val events = probe(query(views, "")).expectNext("p" -> 1L)
      events.expectNoMessage(100.millis)
      views.add(event("p", 2, bucketsAgo(4)))
      events.expectNext("p" -> 2L, "p" -> 3L)
      finish(events)
    }

    "wait until all missing events are there, and deliver them in order" in {
      val views = newTable()
      views.add(event("p", 1, bucketsAgo(4)), event("p", 6, at(6)))
      val events = probe(query(views, "")).expectNext("p" -> 1L)
      List(event("p", 4, at(4)), event("p", 2, bucketsAgo(4, plus = 1.second)), event("p", 5, at(5))).foreach { found =>
        views.add(found)
        events.expectNoMessage(60.millis)
      }
      views.add(event("p", 3, at(3)))
      events.expectNextN((2L to 6L).map("p" -> _))
      finish(events)
    }

    "find missing events of several persistence ids, one after the other" in {
      val views = newTable()
      views.add(event("p", 1, at(1)), event("q", 1, at(2)))
      views.add(event("p", 3, at(5)), event("q", 3, at(6)))
      val events = probe(query(views, "")).expectNext("p" -> 1L, "q" -> 1L)
      views.add(event("q", 2, at(4)))
      events.expectNoMessage(60.millis)
      views.add(event("p", 2, at(3)))
      events.expectNext("p" -> 2L, "p" -> 3L, "q" -> 2L, "q" -> 3L)
      finish(events)
    }

    "fail when a missing event is not found in time" in {
      val views = newTable()
      views.add(event("p", 1, at(1)), event("q", 1, at(2)), event("p", 4, at(4)), event("p", 6, at(6)))
      // The query starts ten time buckets ago, so the eighth query is the first one for this bucket. Number 2 is found.
      views.afterQuery(8)(views.add(event("p", 2, at(3))))
      val events = probe(query(views, "events-by-tag.gap-timeout = 300ms")).expectNext("p" -> 1L, "q" -> 1L)
      events.expectError() match {
        case failure: MissingTaggedEventException =>
          failure.tag shouldBe tag
          failure.missing shouldBe Map("p" -> Set(3L))
          Uuids.unixTimestamp(failure.minOffset) shouldBe at(1)
          Uuids.unixTimestamp(failure.maxOffset) shouldBe at(4)
        case other => fail("Unexpected failure", other)
      }
    }

    "fail without a search when too many events are missing" in {
      val limit = "events-by-tag.max-missing-to-search = 3"
      val views = newTable()
      views.add(event("p", 1, at(1)), event("p", 6, at(2)))
      probe(query(views, limit)).expectNext("p" -> 1L).expectError().getMessage shouldBe
        s"4 missing tagged events for tag [$tag]. Failing without search"
      // a search asks for the same time bucket again
      views.queries.map(_.bucket) shouldBe views.queries.map(_.bucket).distinct

      // This is just not too many.
      val fewer = newTable()
      fewer.add(event("p", 1, at(1)), event("p", 5, at(5)))
      val events = probe(query(fewer, limit)).expectNext("p" -> 1L)
      fewer.add((2 to 4).map(n => event("p", n, at(n))): _*)
      events.expectNextN((2L to 5L).map("p" -> _))
      finish(events)
    }

    "drop duplicates" in {
      val views = newTable()
      // Two nodes have written the same event, or two events with the same number. That happens after a split brain.
      views.add(event("p", 1, at(1)), event("p", 2, at(2)), event("p", 2, at(3)), event("p", 1, at(4)))
      views.add(event("p", 3, at(5)))
      val events = probe(query(views, "")).expectNext("p" -> 1L, "p" -> 2L, "p" -> 3L)
      finish(events)
    }

    // The search of Pekko Persistence Cassandra starts at the offset of the last event, so it doesn't find this one.
    "find a missing event with a lower offset than the last one, because the clock of its node is behind" in {
      val views = newTable()
      views.add(event("p", 1, at(1)), event("p", 3, at(2)))
      val events = probe(query(views, "events-by-tag.eventual-consistency-delay = 200ms")).expectNext("p" -> 1L)
      views.add(event("p", 2, at(0.9)))
      events.expectNext("p" -> 2L, "p" -> 3L)
      finish(events)
    }

    // The query sees them in the wrong order, because the persistent actor has moved to a node with a clock that is
    // behind. Pekko Persistence Cassandra only looks for number 2 before the offset of number 3, and fails.
    "deliver events in order when the offset of one is lower than that of the event before it" in {
      val views = newTable()
      views.add(event("p", 1, at(1)), event("p", 3, at(2)), event("p", 2, at(2.1)), event("p", 4, at(3)))
      val events = probe(query(views, "events-by-tag.eventual-consistency-delay = 200ms"))
      events.expectNextN((1L to 4L).map("p" -> _))
      finish(events)
    }

    "deliver events in order when the offsets of several are in the wrong order" in {
      val views = newTable()
      views.add(event("p", 1, at(1)), event("p", 5, at(2)), event("p", 6, at(3)))
      views.add(event("p", 4, at(1.95)), event("p", 3, at(1.92)), event("p", 2, at(1.98)))
      val events = probe(query(views, "events-by-tag.eventual-consistency-delay = 200ms"))
      events.expectNextN((1L to 6L).map("p" -> _))
      finish(events)
    }
  }

  "A query with an offset" must {

    // The numbers of the first events after the offset have been looked up before.
    "notice that the first event after the offset is missing" in {
      val views = newTable()
      val known = Map("p" -> TagPosition(4, Uuids.startOf(at(2))))
      views.add(event("p", 3, at(1)), event("p", 4, at(2)), event("p", 6, at(4)))
      val events = probe(live(views, from = Some(Uuids.startOf(at(3))), known))
      events.expectNoMessage(100.millis)
      views.add(event("p", 5, at(3.5)))
      events.expectNext("p" -> 5L, "p" -> 6L)
      events.expectNoMessage(50.millis)
      events.cancel()
    }
  }
}
