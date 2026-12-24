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

package com.naturaltransformation.pekko.scylladb.journal

import scala.concurrent.duration._

import org.apache.pekko.stream.testkit.scaladsl.TestSink

/** Events are deleted that a query has not read yet. For the query they are missing, but it must not wait for them. */
class DeleteDuringQuerySpec extends Deletion(JournalSuite.withoutTags + """
      pekko.persistence.scylladb.query.events-by-persistence-id-gap-timeout = 3s
      datastax-java-driver.basic.request.page-size = 2
    """) {

  "A live query" must {
    "go on after events that have been deleted before it could read them" in {
      val pid    = newPid()
      val entity = withEvents(pid, 3)
      val probe  = queries.eventsByPersistenceId(pid, 0, Long.MaxValue).map(_.event).runWith(TestSink[Any]())
      probe.request(2).expectNext(event(1), event(2))
      persist(entity, events(4 to 10): _*)
      deleteTo(entity, 8)
      probe.request(100).expectNext(event(3))
      probe.expectNext(30.seconds, event(9))
      probe.expectNext(event(10))
      probe.cancel()
      stop(entity)
    }
  }

  "A query for current events" must {
    "go on after events that have been deleted before it could read them" in {
      val pid    = newPid()
      val entity = withEvents(pid, 10)
      val probe  = queries.currentEventsByPersistenceId(pid, 0, Long.MaxValue).map(_.event).runWith(TestSink[Any]())
      probe.request(1).expectNext(event(1))
      deleteTo(entity, 8)
      val rest = probe.toStrict(30.seconds)
      // Some of the deleted events may have been in the pages that the query had already.
      (2 to 8).map(last => events((2 to last) ++ (9 to 10))) should contain(rest)
      stop(entity)
    }
  }
}
