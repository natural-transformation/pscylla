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

import com.datastax.oss.driver.api.core.uuid.Uuids

/**
 * The first event that a query sees of a persistence id, when that event doesn't have number 1.
 *
 * Then there may be earlier events that are delayed. Or they are before the offset of the query, or have expired.
 */
class EventsByTagNewPersistenceIdSpec
    extends EventsByTagFixture("EventsByTagNewPersistenceIdSpec")
    with SameDayForWholeTest {

  private def scanFor(time: FiniteDuration) =
    s"events-by-tag.new-persistence-id-scan-timeout = ${time.toMillis}ms"

  /** A query that doesn't look for other events reads every time bucket once. */
  private def extraQueries(views: FakeTagViews): Int =
    views.queries.size - views.queries.map(_.bucket).distinct.size

  "The first event of a persistence id" must {

    "wait until all earlier events have been found" in {
      val views = newTable()
      val time  = currentTime() - 10000
      views.add(event("p", 1, time), event("q", 3, time + 3000))
      val events = probe(live(views, overrides = scanFor(60.seconds))).expectNext("p" -> 1L)
      views.add(event("q", 2, time + 2000))
      events.expectNoMessage(60.millis)
      views.add(event("q", 1, bucketsAgo(1)))
      events.expectNext("q" -> 1L, "q" -> 2L, "q" -> 3L)

      views.add(event("q", 4, currentTime()))
      events.expectNext("q" -> 4L)
      events.cancel()
    }

    "be delivered when no earlier events have been found in time" in {
      val views = newTable()
      views.add(event("q", 3, currentTime() - 1000), event("p", 1, currentTime() - 900))
      all(current(views, overrides = scanFor(2.seconds))) shouldBe List("q" -> 3, "p" -> 1)
      // it has looked there more than once
      views.queries.count(query => Uuids.unixTimestamp(query.to) < currentTime() - 900) should be > 2
    }

    "be delivered after a single look for earlier events when the scan is switched off" in {
      val views = newTable()
      views.add(event("q", 2, currentTime() - 1000), event("q", 3, currentTime() - 900))
      all(current(views, overrides = scanFor(Duration.Zero))) shouldBe List("q" -> 2, "q" -> 3)
      extraQueries(views) shouldBe 3 // two time buckets of the search, and after that the query goes on
    }

    // The clock of the node that has written number 1 was ahead.
    "be delivered after an earlier one with a higher offset, also in an old time bucket" in {
      val overrides = s"${scanFor(Duration.Zero)}\n events-by-tag.eventual-consistency-delay = 300ms"
      List(bucketsAgo(3), currentTime() - 60000).foreach { time =>
        val views = newTable()
        views.add(event("q", 1, time + 300), event("q", 2, time + 100), event("p", 1, time + 200))
        all(current(views, overrides = overrides)).filter(_._1 == "q") shouldBe List("q" -> 1, "q" -> 2)
      }
    }

    "be delivered after an earlier one that was written with a long delay" in {
      val views     = newTable()
      val start     = currentTime() - 60000
      val overrides = s"""
        ${scanFor(Duration.Zero)}
        events-by-tag {
          eventual-consistency-delay = 300ms
          back-track { interval = 1s, period = 5s, long-interval = 120s, long-period = max }
        }
      """
      views.add(event("q", 1, start + 1000), event("q", 2, start + 40000))
      val events = probe(live(views, overrides = overrides)).expectNext("q" -> 1L, "q" -> 2L)
      // The tag write of the first event had failed. The recovery of p writes it now, too late for a back track.
      views.add(event("p", 1, start + 2000))
      events.expectNoMessage(1500.millis)
      views.add(event("p", 2, currentTime()))
      events.expectNext("p" -> 1L, "p" -> 2L)
      events.cancel()
    }

    // The first events may have expired. A query that reads millions of old events must not look for all of them.
    "be delivered right away when those of many others are gone" in {
      val views = newTable()
      val pids  = (100 to 200).map(n => s"p-$n")
      views.add(pids.zipWithIndex.map { case (pid, i) => event(pid, 7, bucketsAgo(3) + i) }: _*)
      all(current(views, overrides = scanFor(Duration.Zero))) shouldBe pids.map(_ -> 7)
      // Each search looks in two time buckets, and then the query goes on.
      extraQueries(views) shouldBe 10 * 3
    }
  }

  "The first event of a persistence id after the offset of a query" must {

    "be delivered right away when the scan is switched off" in {
      val views = newTable()
      val start = currentTime() - 10000
      views.add(event("q", 4, start + 4000), event("q", 5, start + 5000))
      all(current(views, from = Some(Uuids.startOf(start)), overrides = scanFor(Duration.Zero))) shouldBe
        List("q" -> 4, "q" -> 5)
      extraQueries(views) shouldBe 0
    }

    "wait for earlier events after the offset, but not require them" in {
      val views = newTable()
      val start = currentTime() - 10000
      views.add(event("q", 1, start - 1000), event("q", 4, start + 4000))
      // not visible yet when the query sees number 4
      views.afterQuery(1)(views.add(event("q", 3, start + 3000)))
      val overrides = scanFor(100.millis)
      // Number 2 is not found. It is before the offset, like number 1.
      all(current(views, from = Some(Uuids.startOf(start)), overrides = overrides)) shouldBe List("q" -> 3, "q" -> 4)
      views.queries.map(query => Uuids.unixTimestamp(query.from)).min shouldBe start
    }

    "be delivered right away when it is in an old time bucket" in {
      val views = newTable()
      views.add(event("q", 7, bucketsAgo(2)), event("q", 8, bucketsAgo(1)), event("q", 9, currentTime() - 1000))
      all(current(views, from = Some(Uuids.startOf(bucketsAgo(3))), overrides = scanFor(60.seconds))) shouldBe
        List("q" -> 7, "q" -> 8, "q" -> 9)
    }

    "keep the order of the numbers when a query resumes several buckets ago" in {
      val views = newTable()
      val start = bucketsAgo(4, plus = 1.hour)
      val later = bucketsAgo(2, plus = 1.hour)
      val saved = event("p", 6, start)
      views.add(
        saved,
        event("p", 7, start + 200),
        event("p", 8, start + 100),
        event("q", 4, start + 300),
        event("p", 9, later),
        event("r", 3, later + 200),
        event("r", 4, later + 100)
      )
      val overrides = s"${scanFor(100.millis)}\n events-by-tag.eventual-consistency-delay = 300ms"
      all(current(views, from = Some(saved.offset), overrides = overrides)) shouldBe
        List("p" -> 7, "p" -> 8, "q" -> 4, "p" -> 9, "r" -> 3, "r" -> 4)

      // One scan per bucket with new persistence ids, starting after the last event already seen.
      views.firstPositionScans shouldBe Vector(
        saved.offset                -> Uuids.endOf(bucketsAgo(3) - 1),
        event("p", 9, later).offset -> Uuids.endOf(bucketsAgo(1) - 1)
      )
    }

    "skip the lookup in old buckets when offset scanning is disabled" in {
      val views = newTable()
      views.add(event("p", 7, bucketsAgo(2)))
      val overrides = "events-by-tag.offset-scanning-period = 0s"
      all(current(views, from = Some(Uuids.startOf(bucketsAgo(3))), overrides = overrides)) shouldBe List("p" -> 7)
      views.firstPositionScans shouldBe empty
    }
  }

  "A persistence id with many events before the offset of a query" must {
    // The events before the offset are not missing, so it doesn't matter how many there are.
    val overrides = s"""
      ${scanFor(200.millis)}
      events-by-tag.max-missing-to-search = 10
      events-by-tag.back-track.interval = 20ms
    """

    "not let the query fail" in {
      val views = newTable()
      val start = currentTime() - 10000
      views.add(event("q", 1000000, start + 3000))
      views.afterQuery(1)(views.add(event("q", 999999, start + 2000)))
      all(current(views, from = Some(Uuids.startOf(start)), overrides = overrides)) shouldBe
        List("q" -> 999999, "q" -> 1000000)
    }

    "not let the query fail when its next event is delayed" in {
      val views = newTable()
      val start = currentTime() - 10000
      views.add(event("p", 1, start + 5000))
      val events = probe(live(views, from = Some(Uuids.startOf(start)), overrides = overrides)).expectNext("p" -> 1L)
      views.add(event("q", 999999, start + 2000), event("q", 1000000, start + 3000))
      views.add(event("r", 1000000, start + 4000))
      events.expectNext("q" -> 999999L, "q" -> 1000000L, "r" -> 1000000L)
      events.cancel()
    }
  }

  "Too many events after the offset of a query that have not been seen" must {

    // The query would skip some of them otherwise.
    "let the query fail" in {
      val views = newTable()
      val start = currentTime() - 10000
      views.add(event("q", 20, start + 9000))
      views.afterQuery(1)(views.add(event("q", 5, start + 1000)))
      val overrides = s"${scanFor(60.seconds)}\n events-by-tag.max-missing-to-search = 10"
      probe(live(views, from = Some(Uuids.startOf(start)), overrides = overrides)).expectError().getMessage shouldBe
        s"14 missing tagged events for tag [$tag]. Failing without search"
    }
  }

  "Earlier events that have been found" must {

    // Number 2 exists, so 3 and 4 do too. The time of the scan is only for events that may not exist.
    "not be delivered with a gap, also when it takes longer than the scan to find the others" in {
      val views = newTable()
      val time  = currentTime() - 10000
      views.add(event("q", 5, time + 5000))
      views.afterQuery(1)(views.add(event("q", 2, time + 2000)))
      val events = probe(live(views, from = Some(Uuids.startOf(time)), overrides = scanFor(100.millis)))
      events.expectNoMessage(400.millis)
      views.add(event("q", 3, time + 3000), event("q", 4, time + 4000))
      events.expectNextN((2L to 5L).map("q" -> _))
      events.cancel()
    }
  }
}
