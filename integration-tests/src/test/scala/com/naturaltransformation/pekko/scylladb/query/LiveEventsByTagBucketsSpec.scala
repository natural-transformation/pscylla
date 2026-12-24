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

import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures}

import org.apache.pekko.persistence.query.NoOffset

/** The same as [[EventsByTagBucketsSpec]], but new buckets start during the queries. */
class LiveEventsByTagBucketsSpec
    extends ScyllaSpec(TagFixtures.Patient + """
      pekko.persistence.scylladb.events-by-tag {
        bucket-size = Second
        cleanup-old-persistence-ids = 1h
        # Queries only look for delayed events in the current bucket and in the one before. Those are short here.
        # So wait long enough, because a busy machine writes late.
        eventual-consistency-delay = 5s
      }
    """)
    with TagFixtures {

  "A live query for the events of a tag" must {

    "go on when the time bucket changes" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      withProbe(queries.eventsByTag(tag, NoOffset)) { probe =>
        probe.request(100)
        (1 to 16).foreach { n =>
          persistTagged(entity, Set(tag), n)
          expectNoMessage(250.millis) // time passes
        }
        val received = probe.expectNextN(16)
        received.map(_.event) shouldBe (1 to 16)
        received.map(_.timestamp / 1000).distinct.size should be >= 4
        probe.expectNoMessage(200.millis)
      }
    }

    "deliver events of many persistence ids that are persisted during several buckets" in {
      val tag      = newTag()
      val pids     = List.fill(10)(newPid())
      val entities = pids.map(start(_))
      withProbe(queries.eventsByTag(tag, NoOffset)) { probe =>
        probe.request(1000)
        (1 to 15).foreach { n =>
          entities.foreach(persistTagged(_, Set(tag), n))
          expectNoMessage(100.millis) // time passes
        }
        val byPid = probe.expectNextN(150).groupMap(_.persistenceId)(_.event)
        byPid.keySet shouldBe pids.toSet
        byPid.values.foreach(_ shouldBe (1 to 15))
      }
    }
  }
}
