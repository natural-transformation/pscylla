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

import com.naturaltransformation.pekko.scylladb.TestEntity.{PersistAsync, Persisted}
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures}

import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.persistence.query.{EventEnvelope, NoOffset, Offset}
import org.apache.pekko.stream.scaladsl.Sink

/**
 * A query that starts from an offset never finds events that have a lower offset, but were written later. That is what
 * the eventual consistency delay is for. So this needs a longer delay than other tests, because a busy machine writes
 * late.
 */
class ResumedEventsByTagSpec
    extends ScyllaSpec(TagFixtures.Patient + """
      pekko.persistence.scylladb.events-by-tag.eventual-consistency-delay = 2s
    """)
    with TagFixtures {

  "Live queries that go on from the last event of the one before" must {

    "deliver every event once, while events are persisted" in {
      val (tag, size) = (newTag(), 20)
      val rounds      = 1 to 5
      val pids        = List.fill(3)(newPid())
      val entities    = pids.map(start(_))

      val received = rounds.foldLeft(Vector.empty[EventEnvelope]) { (before, round) =>
        entities.foreach(_ ! PersistAsync((1 to size).map(n => Tagged(round -> n, Set(tag)))))
        val offset = before.lastOption.fold[Offset](NoOffset)(_.offset)
        // This is less than there is. So the next query starts somewhere in the middle.
        val some = queries.eventsByTag(tag, offset).take(35).runWith(Sink.seq).futureValue
        receiveN(entities.size, 60.seconds).toSet shouldBe Set(Persisted)
        before ++ some
      }
      val all = received ++ currentEnvelopes(tag, received.last.offset)

      val expected = for { round <- rounds; n <- 1 to size } yield round -> n
      val byPid    = all.groupMap(_.persistenceId)(_.event)
      byPid.keySet shouldBe pids.toSet
      byPid.values.foreach(_ shouldBe expected)
    }
  }
}
