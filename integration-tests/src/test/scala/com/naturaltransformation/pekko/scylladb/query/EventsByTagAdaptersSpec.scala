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

import com.naturaltransformation.pekko.scylladb.query.EventsByTagAdaptersSpec._
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures}

import org.apache.pekko.persistence.journal.{EventAdapter, EventSeq, Tagged}
import org.apache.pekko.persistence.query.NoOffset
import org.apache.pekko.stream.scaladsl.Sink

object EventsByTagAdaptersSpec {

  /** Gives numbers the tag "even" or "odd". They come back as text: 3 becomes nothing, and 4 is there twice. */
  class NumberAdapter extends EventAdapter {
    override def manifest(event: Any): String = s"manifest-$event"

    override def toJournal(event: Any): Any = event match {
      case n: Int => Tagged(n, Set(if (n % 2 == 0) "even" else "odd"))
    }

    override def fromJournal(event: Any, manifest: String): EventSeq = event match {
      case 3      => EventSeq.empty
      case 4      => EventSeq("4a", "4b")
      case n: Int => EventSeq.single(s"$n of $manifest")
    }
  }
}

/** Event adapters are the usual way to give events their tags. */
class EventsByTagAdaptersSpec
    extends ScyllaSpec(TagFixtures.Patient + s"""
      pekko.persistence.scylladb.journal {
        event-adapters.numbers = "${classOf[NumberAdapter].getName}"
        event-adapter-bindings."java.lang.Integer" = numbers
      }
    """)
    with TagFixtures {

  "Events with an event adapter" must {

    "be found by the tags that the adapter gives them, and be converted by it" in {
      val pid = newPid()
      persist(start(pid), 1 to 6: _*)

      currentEventsOfTag("even") shouldBe List("2 of manifest-2", "4a", "4b", "6 of manifest-6")
      currentEventsOfTag("odd") shouldBe List("1 of manifest-1", "5 of manifest-5")
      // Both events have the offset and the sequence number of the event that is stored.
      currentEnvelopes("even").filter(_.sequenceNr == 4).map(_.offset).distinct should have size 1
      queries.eventsByTag("even", NoOffset).map(_.event).take(4).runWith(Sink.seq).futureValue shouldBe
        List("2 of manifest-2", "4a", "4b", "6 of manifest-6")
    }

    "be converted in the same way by queries for the persistence id, and by the recovery" in {
      val pid = newPid()
      persist(start(pid), 1 to 6: _*)
      val expected = List("1 of manifest-1", "2 of manifest-2", "4a", "4b", "5 of manifest-5", "6 of manifest-6")

      currentEvents(pid) shouldBe expected
      queries.eventsByPersistenceId(pid, 0, 6).map(_.event).runWith(Sink.seq).futureValue shouldBe expected
      recover(pid).events shouldBe expected
    }
  }
}
