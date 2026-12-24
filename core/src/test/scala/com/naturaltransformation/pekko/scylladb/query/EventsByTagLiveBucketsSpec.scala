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

/** New time buckets start during this test, and the query forgets persistence ids that had no event for a while. */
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
      // at the right time. Some persistence ids have events all the time. Others have a pause of 3.5 seconds. They are
      // forgotten after two time buckets, which is the default.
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
  }
}
