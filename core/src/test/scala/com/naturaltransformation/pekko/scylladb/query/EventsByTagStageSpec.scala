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

import com.naturaltransformation.pekko.scylladb.journal.TimeBucket
import com.naturaltransformation.pekko.scylladb.query.FakeTagViews.Failing
import com.naturaltransformation.pekko.scylladb.util.TimeUuids.ordering
import com.naturaltransformation.pekko.scylladb.{BucketSize, Second}

import org.scalacheck.Gen
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

/** Queries when all events arrive in time. */
class EventsByTagStageSpec extends EventsByTagFixture("EventsByTagStageSpec") with ScalaCheckPropertyChecks {
  import ordering.mkOrderingOps

  implicit override val generatorDrivenConfig: PropertyCheckConfiguration =
    PropertyCheckConfiguration(minSuccessful = 300)

  /** Times in the past five minutes. Some are at the start of a time bucket, or the same for several persistence ids. */
  private val times: Gen[Long] =
    Gen.oneOf(Gen.choose(0L, 300000L), Gen.choose(0L, 30L).map(_ * 10000)).map(bucketsAgo(6) + _)

  /** The events of up to four persistence ids. */
  private val journals: Gen[Seq[FakeTaggedEvent]] =
    Gen.choose(0, 4).flatMap(Gen.listOfN(_, Gen.listOf(times))).map { timesOfPids =>
      timesOfPids.zipWithIndex.flatMap { case (times, pid) =>
        times.distinct.sorted.zip(LazyList.from(1)).map { case (time, n) =>
          event(s"p$pid", n, time, counter = pid + 1)
        }
      }
    }

  private def inOrder(events: Seq[FakeTaggedEvent]): Seq[Event] =
    events.sortBy(_.offset).map(event => event.persistenceId -> event.number)

  "A query for current events" must {

    "deliver every event once and in the order of the offsets, for any events and pages" in {
      forAll(journals, RandomPages.cuts) { (events, cut) =>
        val views = new FakeTagViews(bucketSize, cut)
        views.add(events: _*)
        all(current(views)) shouldBe inOrder(events)

        // More than one query for a time bucket means that it has looked for missing events, or asks the same again.
        val buckets = views.queries.map(_.bucket.key)
        buckets shouldBe buckets.distinct
        buckets.size should be <= 12
      }
    }

    "deliver only the events after an offset" in {
      forAll(journals, RandomPages.cuts, times) { (events, cut, time) =>
        val views = new FakeTagViews(bucketSize, cut)
        views.add(events: _*)
        // the offset of an event if there is one at that time, because that is what an application has stored
        val offset = events.find(e => Uuids.unixTimestamp(e.offset) == time).fold(Uuids.startOf(time))(_.offset)
        // Most persistence ids don't start with number 1 then. That must not make the query slow.
        val longScan = "events-by-tag.new-persistence-id-scan-timeout = 60s"
        all(current(views, from = Some(offset), overrides = longScan)) shouldBe inOrder(
          events.filter(_.offset > offset)
        )
      }
    }

    "complete when there are no events" in {
      val views = newTable()
      all(current(views)) shouldBe empty
      all(current(views, from = Some(Uuids.startOf(currentTime())))) shouldBe empty
    }

    "find events that become visible before the eventual consistency delay is over" in {
      val views = newTable()
      val time  = currentTime()
      views.add(event("p", 1, time - 1000))
      // This one was written before the query starts, but at first the query doesn't see it.
      views.afterQuery(1)(views.add(event("p", 2, time - 1)))
      val start = Some(Uuids.startOf(time - 2000))
      all(current(views, start, overrides = "events-by-tag.eventual-consistency-delay = 200ms")) shouldBe
        List("p" -> 1, "p" -> 2)
    }

    "not deliver events that are written after it has started" in {
      val views = newTable()
      val time  = currentTime()
      views.add(event("p", 1, time - 1000))
      val query = current(
        views,
        from = Some(Uuids.startOf(time - 2000)),
        overrides = "events-by-tag.eventual-consistency-delay = 200ms"
      )
      views.afterQuery(1)(views.add(event("p", 2, currentTime() + 1)))
      all(query) shouldBe List("p" -> 1)
    }

    "fail when a query fails" in {
      val views   = newTable()
      val failure = new RuntimeException("no replicas")
      views.failNext(Failing.Events, failure)
      probe(current(views)).expectError(failure)
    }

    "deliver the first page, and fail when the second one can't be read" in {
      val views   = newTable()
      val failure = new RuntimeException("no replicas")
      views.add(event("p", 1, currentTime() - 1000), event("p", 2, currentTime() - 900))
      val from = Uuids.startOf(currentTime() - 2000)
      // a query that starts at the end of a time bucket has no events in the first one
      if (!TimeBucket(from, bucketSize).inPast) views.failNext(Failing.SecondPage, failure)
      else views.afterQuery(1)(views.failNext(Failing.SecondPage, failure))
      probe(current(views, from = Some(from))).expectNext("p" -> 1L, "p" -> 2L).expectError(failure)
    }

    "wait for a slow downstream" in {
      val views = newTable()
      views.add((1 to 5).map(n => event("p", n, bucketsAgo(5 - n))): _*)
      val slow = probe(current(views), demand = 0)
      (1L to 4L).foreach { n =>
        slow.request(1).expectNext("p" -> n)
        slow.expectNoMessage(20.millis)
      }
      slow.request(1).expectNext("p" -> 5L).expectComplete()
    }
  }

  "A live query" must {

    "deliver new events, and not complete" in {
      val views = newTable()
      views.add(event("p", 1, bucketsAgo(3)), event("q", 1, bucketsAgo(2)))
      val events = probe(live(views)).expectNext("p" -> 1L, "q" -> 1L)
      events.expectNoMessage(100.millis)
      views.add(event("p", 2, currentTime()))
      events.expectNext("p" -> 2L)
      views.add(event("q", 2, currentTime()), event("p", 3, currentTime() + 1))
      events.expectNext("q" -> 2L, "p" -> 3L)
      events.expectNoMessage(100.millis)
      events.cancel()
    }

    "wait for the eventual consistency delay before it delivers an event" in {
      val views = newTable()
      val time  = currentTime()
      views.add(event("p", 1, time), event("q", 1, time + 100))
      val overrides = "events-by-tag.eventual-consistency-delay = 300ms"
      val events    = probe(live(views, from = Some(Uuids.startOf(time - 1000)), overrides = overrides))
      events.expectNext("p" -> 1L)
      currentTime() should be >= (time + 300)
      events.expectNext("q" -> 1L)
      currentTime() should be >= (time + 400)
      events.cancel()
    }

    "fail when a query fails" in {
      val views  = newTable()
      val events = probe(live(views))
      views.add(event("p", 1, currentTime()))
      events.expectNext("p" -> 1L)
      val failure = new RuntimeException("no replicas")
      views.failNext(Failing.Events, failure)
      events.expectError(failure)
    }
  }
}

/** The time bucket of live events changes during a test. */
class EventsByTagLiveBucketsSpec extends EventsByTagFixture("EventsByTagLiveBucketsSpec") {

  override val bucketSize: BucketSize = Second

  "A live query" must {

    "not miss events when a new time bucket starts" in {
      val views = newTable()
      val start = currentTime()
      // The events have offsets in the future. A query only asks for offsets that are in the past, so it sees each event
      // at the right time.
      val events = (1 to 60).map(n => event(s"p${n % 3}", (n + 2) / 3, start + n * 50))
      views.add(events: _*)
      val overrides = "events-by-tag.eventual-consistency-delay = 100ms"
      val received  = probe(live(views, from = Some(Uuids.startOf(start)), overrides = overrides))
      received.expectNextN(events.map(e => e.persistenceId -> e.number))
      received.cancel()

      views.queries.map(_.bucket).distinct.size should be >= 3
      // A search for a missing event ends at the offset of the event after it. It shows that one has been skipped.
      views.queries.map(_.to) should contain noElementsOf events.map(_.offset)
    }
  }
}
