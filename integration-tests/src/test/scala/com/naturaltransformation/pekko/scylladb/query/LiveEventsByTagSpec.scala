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
import org.apache.pekko.persistence.query.NoOffset
import org.apache.pekko.stream.scaladsl.Sink

class LiveEventsByTagSpec extends ScyllaSpec(TagFixtures.Patient) with TagFixtures {

  "A live query for the events of a tag" must {

    "deliver the events that are stored, and then new ones" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      persistTagged(entity, Set(tag), "1", "2")
      withProbe(queries.eventsByTag(tag, NoOffset).map(_.event)) { probe =>
        probe.request(10).expectNext("1", "2")
        // It doesn't complete.
        probe.expectNoMessage(300.millis)
        persist(entity, "untagged", Tagged("other", Set(newTag())), Tagged("3", Set(tag)))
        probe.expectNext("3")
        persistTagged(entity, Set(tag), "4")
        probe.expectNext("4")
      }
    }

    "wait for the first event of a tag" in {
      val tag = newTag()
      withProbe(queries.eventsByTag(tag, NoOffset).map(_.event)) { probe =>
        probe.request(10).expectNoMessage(300.millis)
        persistTagged(start(newPid()), Set(tag), "first")
        probe.expectNext("first")
      }
    }

    "find persistence ids that are new" in {
      val tag = newTag()
      withProbe(queries.eventsByTag(tag, NoOffset).map(e => e.persistenceId -> e.event)) { probe =>
        probe.request(10)
        (1 to 5).foreach { n =>
          val pid = newPid()
          persistTagged(start(pid), Set(tag), n)
          probe.expectNext(pid -> n)
        }
      }
    }

    "deliver not more than what was requested, and lose nothing" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      persistTagged(entity, Set(tag), 1 to 5: _*)
      withProbe(queries.eventsByTag(tag, NoOffset).map(_.event)) { probe =>
        probe.ensureSubscription().expectNoMessage(200.millis)
        probe.request(2).expectNext(1, 2).expectNoMessage(200.millis)
        persistTagged(entity, Set(tag), 6 to 10: _*)
        (3 to 10).foreach(n => probe.requestNext() shouldBe n)
        probe.request(1).expectNoMessage(200.millis)
        persistTagged(entity, Set(tag), 11)
        probe.expectNext(11)
      }
    }

    "work many times at once, for the same and for other tags" in {
      val tags     = List(newTag(), newTag())
      val entities = List.fill(3)(start(newPid()))
      val received = tags.map { tag =>
        tag -> List.fill(8)(queries.eventsByTag(tag, NoOffset).map(_.event).take(9).runWith(Sink.seq))
      }
      (1 to 3).foreach { n =>
        entities.zipWithIndex.foreach { case (entity, i) =>
          persist(entity, tags.map(tag => Tagged(s"$tag/$i/$n", Set(tag))): _*)
        }
      }
      received.foreach { case (tag, results) =>
        val expected = for { i <- 0 to 2; n <- 1 to 3 } yield s"$tag/$i/$n"
        results.foreach(_.futureValue should contain theSameElementsAs expected)
      }
    }

    "deliver everything once, and in the order of each persistence id, when many actors persist at once" in {
      val (tag, each) = (newTag(), 1 to 40)
      val pids        = List.fill(25)(newPid())
      val entities    = pids.map(start(_))
      withProbe(queries.eventsByTag(tag, NoOffset)) { probe =>
        probe.request(10000)
        entities.foreach(_ ! PersistAsync(each.map(Tagged(_, Set(tag)))))
        expectAll(entities.size)

        val received = probe.expectNextN((pids.size * each.size).toLong)
        probe.expectNoMessage(300.millis)
        val byPid = received.groupMap(_.persistenceId)(_.event)
        byPid.keySet shouldBe pids.toSet
        byPid.values.foreach(_ shouldBe each)
      }
    }
  }

  private def expectAll(persisted: Int): Unit =
    receiveN(persisted, 60.seconds).toSet shouldBe Set(Persisted)
}
