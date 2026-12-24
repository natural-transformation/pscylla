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

import scala.annotation.tailrec
import scala.concurrent.duration._

import com.naturaltransformation.pekko.scylladb.journal.Serialized
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures}

import org.apache.pekko.persistence.query.{EventEnvelope, NoOffset}
import org.apache.pekko.stream.testkit.TestSubscriber

/**
 * A live query forgets persistence ids that had no event for a long time (cleanup-old-persistence-ids). By default that
 * is twice the size of a time bucket. Here it is much shorter, and the first event is older instead. So the query can't
 * find that one again, because it only looks for delayed events in the last two time buckets.
 */
class ForgottenPersistenceIdSpec
    extends ScyllaSpec(
      TagFixtures.startingFrom(hoursAgo = 4) + """
      pekko.persistence.scylladb.events-by-tag {
        cleanup-old-persistence-ids = 2s
        gap-timeout = 4s
        back-track {
          interval = 200ms
          period = 1500ms
          long-period = 1500ms
        }
      }
    """
    )
    with TagFixtures {

  /**
   * Writes events of other persistence ids for some time, and reads them. So the query knows how time passes.
   *
   * @return the time of the last event that the query has delivered
   */
  @tailrec private def letTimePass(tag: String, probe: TestSubscriber.Probe[EventEnvelope], until: Deadline): Long = {
    val pid = newPid()
    writeTagView(tag, 1, newEvent(pid, 1, Set(tag)))
    val next = probe.expectNext()
    next.persistenceId shouldBe pid
    if (until.hasTimeLeft()) letTimePass(tag, probe, until) else next.timestamp
  }

  private def longAgo(pid: String, tag: String): Serialized =
    newEvent(pid, 1, Set(tag), offsetAt(System.currentTimeMillis() - 3.hours.toMillis))

  "A live query that has forgotten a persistence id" must {

    "deliver its next event" in {
      val (pid, tag) = (newPid(), newTag())
      writeTagView(tag, 1, longAgo(pid, tag))
      withProbe(queries.eventsByTag(tag, NoOffset)) { probe =>
        probe.request(1000).expectNext().sequenceNr shouldBe 1
        letTimePass(tag, probe, until = 5.seconds.fromNow)

        writeTagView(tag, 2, newEvent(pid, 2, Set(tag)))
        probe.expectNext().sequenceNr shouldBe 2
      }
    }

    "deliver its next event when that one is delayed" in {
      val (pid, tag) = (newPid(), newTag())
      writeTagView(tag, 1, longAgo(pid, tag))
      withProbe(queries.eventsByTag(tag, NoOffset)) { probe =>
        probe.request(1000).expectNext().sequenceNr shouldBe 1
        val last = letTimePass(tag, probe, until = 5.seconds.fromNow)

        // The query is already after this one. It can't find the first event any more, but it has delivered that before.
        writeTagView(tag, 2, newEvent(pid, 2, Set(tag), offsetAt(last - 100)))
        val next = probe.expectNext()
        next.persistenceId shouldBe pid
        next.sequenceNr shouldBe 2
      }
    }
  }
}
