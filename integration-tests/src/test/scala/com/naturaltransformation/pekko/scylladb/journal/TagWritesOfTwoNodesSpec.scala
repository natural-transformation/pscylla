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

import com.naturaltransformation.pekko.scylladb.TestEntity.{PersistAsync, Persisted}
import com.naturaltransformation.pekko.scylladb.query.scaladsl.ScyllaReadJournal
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures}

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.persistence.query.{NoOffset, PersistenceQuery}

/** Every node has tag writers of its own. They write to the same tables, and don't know about each other. */
class TagWritesOfTwoNodesSpec extends ScyllaSpec(TagFixtures.Patient) with TagFixtures {

  private lazy val other: ActorSystem              = anotherNode()
  private lazy val otherQueries: ScyllaReadJournal =
    PersistenceQuery(other).readJournalFor[ScyllaReadJournal](ScyllaReadJournal.Identifier)

  override protected def afterAll(): Unit = {
    shutdown(other, duration = 30.seconds)
    super.afterAll()
  }

  "Two nodes" must {

    "write events with the same tag at the same time" in {
      val (tag, rounds, size) = (newTag(), 1 to 5, 20)
      val pids                = List.fill(12)(newPid())
      val entities            = pids.zipWithIndex.map { case (pid, i) => start(pid, in = if (i % 2 == 0) system else other) }

      withProbe(queries.eventsByTag(tag, NoOffset)) { here =>
        withProbe(otherQueries.eventsByTag(tag, NoOffset), in = other) { there =>
          val probes = List(here, there)
          probes.foreach(_.request(10000))
          rounds.foreach { round =>
            entities.foreach(_ ! PersistAsync((1 to size).map(n => Tagged(round -> n, Set(tag)))))
            receiveN(entities.size, 60.seconds).toSet shouldBe Set(Persisted)
          }
          // Each node delivers the events of both.
          val expected = for { round <- rounds; n <- 1 to size } yield round -> n
          probes.foreach { probe =>
            val byPid = probe.expectNextN((pids.size * expected.size).toLong).groupMap(_.persistenceId)(_.event)
            byPid.keySet shouldBe pids.toSet
            byPid.values.foreach(_ shouldBe expected)
            probe.expectNoMessage(200.millis)
          }
        }
      }
      pids.foreach(pid => tagNumbers(tag, pid) shouldBe numbered(1L to 100L))
    }

    "go on with the numbers of a persistence id that moves between them" in {
      val (pid, tag) = (newPid(), newTag())
      val moves      = List(system, other, system, other, other, system)
      withProbe(queries.eventsByTag(tag, NoOffset).map(_.event)) { probe =>
        probe.request(100)
        // The tag writers must not use what they remember of the last time.
        moves.zipWithIndex.foreach { case (node, i) =>
          val entity = start(pid, in = node)
          persistTagged(entity, Set(tag), 3 * i + 1, 3 * i + 2, 3 * i + 3)
          stop(entity)
          tagNumbers(tag, pid) shouldBe numbered(1L to 3L * i + 3)
        }
        probe.expectNextN(1 to 18).expectNoMessage(200.millis)
      }
    }
  }
}
