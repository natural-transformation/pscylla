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

import com.naturaltransformation.pekko.scylladb.util.TimeUuids.ordering
import com.naturaltransformation.pekko.scylladb.{BucketSize, Second}

/**
 * New time buckets start during these tests. By default a query forgets persistence ids that had no event for two time
 * buckets, so that is two seconds here.
 */
class EventsByTagLiveBucketsSpec extends EventsByTagFixture("EventsByTagLiveBucketsSpec") {

  override val bucketSize: BucketSize = Second

  private val overrides = """
    events-by-tag {
      eventual-consistency-delay = 100ms
      back-track.interval = 50ms
    }
  """

  "A live query" must {

    "not miss events when a new time bucket starts, and deliver none twice" in {
      val views = newTable()
      val start = currentTime()
      // The events have offsets in the future. A query only asks for offsets that are in the past, so it sees each event
      // at the right time. Some persistence ids have events all the time. Others are forgotten between two events.
      val events = (1 to 90).map(n => event(s"p${n % 3}", (n + 2) / 3, start + n * 50)) ++
        (1 to 2).flatMap(n => (1 to 5).map(pid => event(s"q$pid", n, start + n * 3500 - 3400 + pid)))
      views.add(events: _*)
      val received = probe(live(views, from = Some(Uuids.startOf(start)), overrides = overrides))
      received.expectNextN(events.sortBy(_.offset).map(event => event.persistenceId -> event.number))
      received.expectNoMessage(200.millis)
      received.cancel()

      views.queries.map(_.bucket).distinct.size should be >= 4
      views.backTracks should not be empty
      // A search for a missing event starts further back than the query before it. So no event was skipped at first.
      views.queries.map(_.from) shouldBe sorted
    }

    "deliver a delayed event of a persistence id that it has forgotten" in {
      val views = newTable()
      val start = currentTime()
      views.add(event("p", 1, start), event("p", 2, start + 1))
      views.add((1 to 5).map(n => event("q", n, start + n * 1000)): _*)
      val events = probe(live(views, from = None, overrides = overrides))
      events.expectNext("p" -> 1L, "p" -> 2L)
      events.expectNextN((1L to 5L).map("q" -> _))
      // The first two events of p are too old to be found again. That must not matter.
      views.add(event("p", 3, start + 4900))
      events.expectNext("p" -> 3L)
      events.cancel()
    }

    "not deliver events again after downstream was busy for a long time" in {
      val views = newTable()
      val start = currentTime()
      views.add((1 to 6).map(n => event("p", n, start + n)): _*)
      val events = probe(live(views, from = None, overrides = overrides), demand = 3)
      events.expectNextN((1L to 3L).map("p" -> _))
      // Numbers 4 to 6 wait for demand. The query stays where it is, although it has forgotten p after four seconds.
      events.expectNoMessage(4500.millis)
      events.request(1000).expectNextN((4L to 6L).map("p" -> _))
      events.expectNoMessage(200.millis)
      events.cancel()
    }
  }
}
