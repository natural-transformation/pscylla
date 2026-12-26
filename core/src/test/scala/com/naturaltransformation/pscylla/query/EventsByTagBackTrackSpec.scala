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

import java.util.UUID

import scala.concurrent.duration._

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pscylla.query.FakeTagViews.Failing

import org.apache.pekko.NotUsed
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.stream.testkit.TestSubscriber

/**
 * Events that become visible after the query has passed their offsets. A back track finds them, also when no later event
 * of the persistence id shows that they are missing.
 */
class EventsByTagBackTrackSpec extends EventsByTagFixture("EventsByTagBackTrackSpec") with SameDayForWholeTest {

  private val backTrack = "events-by-tag.back-track.interval = 20ms"

  private type Query = (FakeTagViews, Option[UUID], String) => Source[Event, NotUsed]
  private type Probe = TestSubscriber.Probe[Event]

  private val currentQuery: Query = (views, from, overrides) => current(views, from, overrides = overrides)
  private val liveQuery: Query    = (views, from, overrides) => live(views, from, overrides = overrides)

  /** Adds events, and waits until the query looks for them. */
  private def addDelayed(views: FakeTagViews, events: FakeTaggedEvent*): Unit = {
    val before = views.queries.size
    views.add(events: _*)
    eventually(views.queries.size should be > before)
  }

  "A query for current events" must {
    behave like findingDelayedEvents(currentQuery, _.expectComplete())
  }

  "A live query" must {
    behave like findingDelayedEvents(
      liveQuery,
      { events =>
        events.expectNoMessage(100.millis)
        events.cancel()
      }
    )
  }

  /**
   * These queries wait for downstream, so they have not finished when the delayed events arrive.
   *
   * @param finish checks that there are no more events
   */
  private def findingDelayedEvents(query: Query, finish: Probe => Unit): Unit = {

    // Pekko Persistence Cassandra continues at the current time after the search. A query for current events then ends
    // without the rows that it has read before and that downstream has not asked for. A live query finds them with its
    // next back track.
    "deliver the rows that wait for a slow downstream when it finds a delayed event" in {
      val views = newTable()
      val time  = currentTime() - 10000
      views.add((1 to 5).map(n => event("p", n, time + n * 1000)): _*)
      val events = probe(query(views, None, backTrack), demand = 2).expectNext("p" -> 1L, "p" -> 2L)
      addDelayed(views, event("q", 1, time + 1500))
      events.request(1000).expectNext("q" -> 1L, "p" -> 3L, "p" -> 4L, "p" -> 5L)
      finish(events)
    }

    // Pekko Persistence Cassandra also looks before the offset. It delivers numbers 1 and 2 too, or fails when they are
    // older than the previous time bucket.
    "not require events before its offset when it finds a delayed event of an unknown persistence id" in {
      val views = newTable()
      val start = currentTime() - 10000
      views.add((1 to 3).map(n => event("p", n, start + n * 1000)): _*)
      views.add(event("q", 1, start - 2000), event("q", 2, start - 1000))
      val overrides = s"$backTrack\n events-by-tag.gap-timeout = 1s"
      val events    = probe(query(views, Some(Uuids.startOf(start)), overrides), demand = 2)
      events.expectNext("p" -> 1L, "p" -> 2L)
      addDelayed(views, event("q", 3, start + 500))
      events.request(1000).expectNext("q" -> 3L, "p" -> 3L)
      finish(events)
    }

    "deliver delayed events in the order of their offsets, along with those that it has found before" in {
      val views = newTable()
      val time  = currentTime() - 10000
      views.add(event("p", 1, time + 5000), event("p", 2, time + 6000))
      val events = probe(query(views, None, backTrack), demand = 1).expectNext("p" -> 1L)
      addDelayed(views, event("q", 1, time + 1000), event("q", 2, time + 3000))
      events.request(1).expectNext("q" -> 1L)
      // number 2 has been found too, and is waiting for downstream
      addDelayed(views, event("r", 1, time + 2000), event("q", 3, time + 4000))
      events.request(1000).expectNext("r" -> 1L, "q" -> 2L, "q" -> 3L, "p" -> 2L)
      finish(events)
    }
  }

  "A back track" must {

    "find events of known and new persistence ids" in {
      val views = newTable()
      val time  = currentTime() - 10000
      views.add(event("p", 1, time), event("q", 1, time + 5000))
      val events = probe(live(views, overrides = backTrack)).expectNext("p" -> 1L, "q" -> 1L)
      views.add(event("p", 2, time + 1000))
      events.expectNext("p" -> 2L)
      views.add(event("r", 1, time + 2000))
      events.expectNext("r" -> 1L)

      // Everything goes on as usual after that.
      views.add(event("p", 3, currentTime()), event("r", 2, currentTime() + 1))
      events.expectNext("p" -> 3L, "r" -> 2L)
      events.expectNoMessage(100.millis)
      events.cancel()
    }

    // The clock of the node that has written them is behind that of the node before it.
    "find events with lower offsets than the last one that the query has seen of the persistence id" in {
      val views     = newTable()
      val time      = currentTime() - 60000
      val overrides = """
        query.refresh-interval = 100ms
        events-by-tag {
          eventual-consistency-delay = 5s
          gap-timeout = 2s
          back-track { interval = 200ms, period = 5s, long-interval = 120s, long-period = max }
        }
      """
      views.add(event("p", 1, time), event("p", 2, time + 10000), event("q", 1, time + 12200))
      val events = probe(live(views, overrides = overrides)).expectNext("p" -> 1L, "p" -> 2L, "q" -> 1L)
      // The back track sees only number 4, because number 3 is more than 5 seconds before the last offset.
      views.add(event("p", 3, time + 6600), event("p", 4, time + 11700))
      events.expectNext("p" -> 3L, "p" -> 4L)
      events.cancel()
    }

    "find events in the previous time bucket" in {
      val views = newTable()
      views.add(event("p", 1, bucketsAgo(1)), event("q", 1, currentTime() - 1000))
      val events = probe(live(views, overrides = backTrack)).expectNext("p" -> 1L, "q" -> 1L)
      views.add(event("p", 2, bucketsAgo(1, plus = 1.hour)), event("r", 1, bucketsAgo(1, plus = 2.hours)))
      events.expectNext("p" -> 2L, "r" -> 1L)
      events.cancel()
    }

    "not wait for the next poll when a query is in progress" in {
      val views = newTable()
      views.add(event("p", 1, bucketsAgo(1, plus = 2.hours)))
      // the first query is the one for yesterday
      val queryOfToday = views.holdQuery(2)
      val overrides    = s"$backTrack\n query.refresh-interval = 1h"
      val events       = probe(live(views, from = Some(Uuids.startOf(bucketsAgo(1))), overrides = overrides))
      events.expectNext("p" -> 1L)
      views.add(event("q", 1, bucketsAgo(1, plus = 1.hour)))
      val before = views.backTracks.size
      eventually(views.backTracks.size should be > before + 1)
      queryOfToday.success(())
      events.expectNext("q" -> 1L)
      events.cancel()
    }

    "wait for the events before a delayed one" in {
      val views = newTable()
      val time  = currentTime() - 10000
      views.add(event("p", 1, time + 5000))
      val events = probe(live(views, overrides = backTrack)).expectNext("p" -> 1L)
      addDelayed(views, event("q", 3, time + 3000))
      views.add(event("q", 1, time + 1000))
      events.expectNoMessage(60.millis)
      views.add(event("q", 2, time + 2000))
      events.expectNext("q" -> 1L, "q" -> 2L, "q" -> 3L)
      events.cancel()
    }

    "not look before the offset where the query has started" in {
      val views = newTable()
      val start = currentTime() - 10000
      views.add(event("p", 1, start + 5000))
      val events = probe(live(views, from = Some(Uuids.startOf(start)), overrides = backTrack)).expectNext("p" -> 1L)
      views.add(event("q", 1, start - 1))
      events.expectNoMessage(100.millis)
      eventually(views.backTracks.size should be > 3)
      views.backTracks.map { case (from, _) => Uuids.unixTimestamp(from) }.min shouldBe start
      events.cancel()
    }

    "look further back once in a while" in {
      val views = newTable()
      val time  = currentTime() - 10000
      views.add(event("p", 1, time + 9000))
      // the long period is as long as possible
      val overrides = s"""
        $backTrack
        events-by-tag.back-track {
          period = 2s
          long-interval = 500ms
        }
      """
      val events = probe(live(views, overrides = overrides)).expectNext("p" -> 1L)
      // the first one can be found by every back track, and the second one only by a long one
      views.add(event("q", 1, time + 8000), event("r", 1, time + 1000))
      events.expectNextUnordered("q" -> 1L, "r" -> 1L)
      events.cancel()

      val starts = views.backTracks.map { case (from, _) => Uuids.unixTimestamp(from) }
      starts should contain(time + 7000)
      starts should contain(bucketsAgo(1))
    }

    "be repeated when it fails, without a failure of the query" in {
      val views = newTable()
      val time  = currentTime() - 10000
      views.add(event("p", 1, time + 5000))
      val events = probe(live(views, overrides = backTrack)).expectNext("p" -> 1L)
      views.failNext(Failing.BackTrack, new RuntimeException("no replicas"))
      views.add(event("q", 1, time))
      events.expectNext("q" -> 1L)
      events.cancel()
    }

    "fail the query when there are too many events to look for" in {
      val views = newTable()
      val time  = currentTime() - 10000
      views.add(event("p", 1, time + 5000))
      val overrides = s"$backTrack\n events-by-tag.max-missing-to-search = 3"
      val events    = probe(live(views, overrides = overrides)).expectNext("p" -> 1L)
      views.add(event("q", 4, time + 4))
      events.expectError().getMessage shouldBe s"4 missing tagged events for tag [$tag]. Failing without search"
    }
  }

  "A persistence id that had no event for a while" must {
    val shortMemory = s"$backTrack\n events-by-tag.cleanup-old-persistence-ids = 200ms"

    /** Waits until the query has cleaned up a few times. It back tracks every 20 ms. */
    def awaitCleanUp(views: FakeTagViews): Unit = {
      val before = views.backTracks.size
      eventually(views.backTracks.size should be > before + 50)
    }

    "be forgotten" in {
      val views = newTable()
      val time  = currentTime()
      views.add(event("p", 1, time - 10000), event("q", 1, time - 1000))
      val events = probe(live(views, overrides = shortMemory)).expectNext("p" -> 1L, "q" -> 1L)
      awaitCleanUp(views)
      // The query doesn't know any more that it has seen number 1 of p, so it doesn't look for number 2.
      views.add(event("p", 3, currentTime()))
      events.expectNext("p" -> 3L)
      events.cancel()
    }

    "forget the first number from a past bucket as well" in {
      val views = newTable()
      val time  = bucketsAgo(3)
      views.add(event("p", 7, time + 10), event("q", 1, time + 10000), event("p", 8, time + 10100))
      val events = probe(live(views, from = Some(Uuids.startOf(time)), overrides = shortMemory), demand = 2)
      events.expectNext("p" -> 7L, "q" -> 1L)
      awaitCleanUp(views)
      // The old first number (7) has already been delivered. Don't ask for it again.
      events.request(1).expectNext("p" -> 8L)
      events.cancel()
    }

    "still get its delayed events" in {
      val views = newTable()
      val time  = currentTime()
      views.add(event("p", 1, bucketsAgo(4)), event("p", 2, bucketsAgo(3)), event("q", 1, time - 1000))
      val events = probe(live(views, overrides = shortMemory)).expectNext("p" -> 1L, "p" -> 2L, "q" -> 1L)
      awaitCleanUp(views)
      // The first two events of p are too old to be found again. That must not matter.
      views.add(event("p", 3, time - 1100))
      events.expectNext("p" -> 3L)
      events.cancel()
    }

    "not get its last events again after downstream was busy for a long time" in {
      val views = newTable()
      val time  = currentTime() - 1000
      views.add((1 to 6).map(n => event("p", n, time + n)): _*)
      val events = probe(live(views, overrides = shortMemory), demand = 3).expectNextN((1L to 3L).map("p" -> _))
      // Numbers 4 to 6 wait for demand. So the query stays where it is, and the time that it remembers p passes.
      awaitCleanUp(views)
      events.request(1000).expectNextN((4L to 6L).map("p" -> _))
      events.expectNoMessage(200.millis)
      events.cancel()
    }
  }
}
