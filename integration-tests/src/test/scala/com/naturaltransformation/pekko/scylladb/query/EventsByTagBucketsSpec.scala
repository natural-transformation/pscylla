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

import scala.concurrent.Future
import scala.concurrent.duration._

import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures}

import org.apache.pekko.persistence.query.NoOffset
import org.apache.pekko.stream.scaladsl.Sink

/** Every time bucket of a tag is a partition of its own. Buckets of one second show what happens after hours. */
class EventsByTagBucketsSpec
    extends ScyllaSpec(TagFixtures.Patient + """
      pekko.persistence.scylladb.events-by-tag {
        bucket-size = Second
        cleanup-old-persistence-ids = 1h
      }
    """)
    with TagFixtures {

  "Queries for the events of a tag" must {

    "walk through time buckets, with and without events" in {
      val (p1, p2, tag) = (newPid(), newPid(), newTag())
      // Milliseconds before now. Some buckets have several events, and most have none.
      val ages   = List(90000, 89990, 61000, 60001, 60000, 59999, 30500, 9000, 8999, 3000).map(_.toLong)
      val now    = System.currentTimeMillis()
      val events = ages.zipWithIndex.map { case (age, i) =>
        newEvent(if (i % 2 == 0) p1 else p2, i / 2 + 1, Set(tag), offsetAt(now - age))
      }
      events.foreach(event => writeTagView(tag, event.sequenceNr, event))
      val expected = events.map(event => textOf(event.persistenceId, event.sequenceNr))

      val all = currentEnvelopes(tag)
      all.map(_.event) shouldBe expected
      queries.eventsByTag(tag, NoOffset).map(_.event).take(10).runWith(Sink.seq).futureValue shouldBe expected

      // The offsets are in buckets of the past, except for a very slow machine. So the first event may have any number.
      val resumed = Future.traverse(all)(e => queries.currentEventsByTag(tag, e.offset).map(_.event).runWith(Sink.seq))(
        implicitly,
        system.dispatcher
      )
      resumed.futureValue shouldBe expected.indices.map(i => expected.drop(i + 1))
    }
  }

  "The recovery of a persistent actor" must {

    "repair events that are in different time buckets" in {
      val (pid, tag) = (newPid(), newTag())
      val now        = System.currentTimeMillis()
      // One write contains all of them. The tag writer has to split it, because a batch is for one bucket.
      val events = (1 to 40).map(n => newEvent(pid, n, Set(tag), offsetAt(now - 60000 + n * 300)))
      writeMessages(events)

      persistTagged(start(pid), Set(tag), "new")
      tagNumbers(tag, pid) shouldBe numbered(1L to 41L)
      val envelopes = currentEnvelopes(tag)
      envelopes.map(_.event) shouldBe (1L to 40L).map(textOf(pid, _)) :+ "new"
      envelopes.map(_.timestamp / 1000).distinct.size should be > 10
    }
  }
}
