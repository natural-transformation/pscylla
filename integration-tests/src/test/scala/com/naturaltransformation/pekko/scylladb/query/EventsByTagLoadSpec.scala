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

import com.naturaltransformation.pekko.scylladb.TestEntity.{PersistAsync, Persisted}
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures}

import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.persistence.query.{EventEnvelope, NoOffset}
import org.apache.pekko.stream.scaladsl.{Flow, Sink}

/** Many persistence ids, tags and queries at the same time. The tag writers are busy, and write in small batches. */
class EventsByTagLoadSpec
    extends ScyllaSpec(TagFixtures.Patient + """
      pekko.persistence.scylladb.events-by-tag {
        bucket-size = Minute
        cleanup-old-persistence-ids = 1h
        max-message-batch-size = 7
      }
      datastax-java-driver.profiles.pekko-persistence-scylladb-profile.basic.request.page-size = 50
    """)
    with TagFixtures {

  private val rounds = 1 to 6
  private val each   = 1 to 10

  "Queries by tag" must {
    "deliver every event once, and in the order of each persistence id, to fast and slow consumers" in {
      val pids     = List.fill(20)(newPid())
      val tags     = List.fill(3)(newTag())
      val total    = pids.size * rounds.size * each.size
      val slowly   = Flow[EventEnvelope].throttle(400, 1.second)
      val received = tags.flatMap { tag =>
        List(Flow[EventEnvelope], Flow[EventEnvelope], slowly).map { consumer =>
          queries.eventsByTag(tag, NoOffset).via(consumer).take(total.toLong).runWith(Sink.seq)
        }
      }

      rounds.foreach { round =>
        // Every actor stops after each round, and starts again.
        val entities = pids.map(start(_))
        entities.foreach(_ ! PersistAsync(each.map(n => Tagged(round -> n, tags.toSet))))
        receiveN(entities.size, 60.seconds).toSet shouldBe Set(Persisted)
        entities.foreach(stop)
      }

      val expected = for { round <- rounds; n <- each } yield round -> n
      Future.sequence(received)(implicitly, system.dispatcher).futureValue(timeout(60.seconds)).foreach { envelopes =>
        val byPid = envelopes.groupMap(_.persistenceId)(_.event)
        byPid.keySet shouldBe pids.toSet
        byPid.values.foreach(_ shouldBe expected)
      }
      tags.foreach(tag => currentEnvelopes(tag) should have size total)
      for { tag <- tags; pid <- pids } tagNumbers(tag, pid) shouldBe numbered(1L to expected.size.toLong)
    }
  }
}
