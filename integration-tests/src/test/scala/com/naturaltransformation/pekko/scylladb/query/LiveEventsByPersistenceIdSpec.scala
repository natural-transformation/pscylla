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

import com.naturaltransformation.pekko.scylladb.TestEntity.{DeleteTo, PersistAll, PersistAsync, Persisted}
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures}

import org.apache.pekko.persistence.DeleteMessagesSuccess
import org.apache.pekko.stream.scaladsl.{Sink, Source}

class LiveEventsByPersistenceIdSpec extends ScyllaSpec(EventsByPersistenceIdSpec.Config) with TagFixtures {

  private def sequenceNrs(pid: String, from: Long = 0, to: Long = Long.MaxValue): Source[Long, Any] =
    queries.eventsByPersistenceId(pid, from, to).map(_.sequenceNr)

  "A live query for the events of a persistence id" must {

    "deliver the events that are stored, and then new ones, in all partitions" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, 1 to 8: _*)
      withProbe(sequenceNrs(pid)) { probe =>
        probe.request(100).expectNextN(1L to 8L).expectNoMessage(300.millis)
        persist(entity, 9)
        probe.expectNext(9L)
        // up to the end of the partition, and then the next ones
        persist(entity, 10)
        probe.expectNext(10L)
        persist(entity, 11 to 23: _*)
        probe.expectNextN(11L to 23L).expectNoMessage(200.millis)
      }
    }

    "find new events when a write leaves a partition empty" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, 1 to 5: _*)
      withProbe(sequenceNrs(pid)) { probe =>
        probe.request(100).expectNextN(1L to 5L).expectNoMessage(200.millis)
        // These are all in partition 2, because the last one belongs there. Partition 1 stays empty.
        entity ! PersistAll((6 to 11).toList)
        expectMsg(Persisted)
        probe.expectNextN(6L to 11L)
        persist(entity, 12)
        probe.expectNext(12L)
      }
    }

    "complete after the last sequence number that is wanted" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, 1, 2)
      withProbe(sequenceNrs(pid, from = 2, to = 4)) { probe =>
        probe.request(100).expectNext(2L).expectNoMessage(200.millis)
        persist(entity, 3, 4, 5)
        probe.expectNext(3L, 4L).expectComplete()
      }
      sequenceNrs(pid, from = 3, to = 2).runWith(Sink.seq).futureValue shouldBe empty
    }

    "wait for a persistence id that doesn't exist yet" in {
      val pid = newPid()
      withProbe(sequenceNrs(pid)) { probe =>
        probe.request(100).expectNoMessage(200.millis)
        persist(start(pid), 1, 2)
        probe.expectNext(1L, 2L)
      }
    }

    "start after the events that are stored" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, 1 to 3: _*)
      withProbe(sequenceNrs(pid, from = 8)) { probe =>
        probe.request(100).expectNoMessage(200.millis)
        persist(entity, 4 to 9: _*)
        probe.expectNext(8L, 9L)
      }
    }

    "deliver not more than what was requested, and lose nothing" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, 1 to 7: _*)
      withProbe(sequenceNrs(pid)) { probe =>
        probe.request(3).expectNext(1L, 2L, 3L).expectNoMessage(200.millis)
        persist(entity, 8 to 14: _*)
        (4L to 14L).foreach(nr => probe.requestNext() shouldBe nr)
        probe.request(1).expectNoMessage(200.millis)
        persist(entity, 15)
        probe.expectNext(15L)
      }
    }

    "deliver new events after others have been deleted" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, 1 to 12: _*)
      entity ! DeleteTo(7)
      expectMsg(DeleteMessagesSuccess(7))
      withProbe(sequenceNrs(pid)) { probe =>
        probe.request(100).expectNextN(8L to 12L)
        // The query is already after these.
        entity ! DeleteTo(12)
        expectMsg(DeleteMessagesSuccess(12))
        persist(entity, 13, 14)
        probe.expectNext(13L, 14L)
      }
      withProbe(sequenceNrs(pid))(_.request(100).expectNext(13L, 14L))
    }

    "wait for an event that becomes visible later than the next ones" in {
      val pid    = newPid()
      val events = newEvents(pid, 1L to 7L)(_ => Set.empty)
      writeMessages(events.take(4))
      withProbe(sequenceNrs(pid)) { probe =>
        probe.request(100).expectNextN(1L to 4L)
        events.drop(5).foreach(event => writeMessages(List(event)))
        probe.expectNoMessage(700.millis)
        writeMessages(List(events(4)))
        probe.expectNextN(5L to 7L)
      }
    }

    "go on from any sequence number, while events are persisted" in {
      val (pid, other) = (newPid(), newPid())
      val entities     = List(pid, other).map(start(_))
      // Every query takes a part of the events, and the next one goes on after it.
      val received = (0 until 8).flatMap { round =>
        entities.foreach(_ ! PersistAsync((1 to 7).toList))
        val part = sequenceNrs(pid, from = round * 7L + 1).take(7).runWith(Sink.seq).futureValue
        receiveN(entities.size, 60.seconds)
        part
      }
      received shouldBe (1L to 56L)
    }

    "work many times at once, for the same and for other persistence ids" in {
      val pids     = List.fill(5)(newPid())
      val received = List.fill(4)(pids).flatten.map(pid => sequenceNrs(pid, to = 12).runWith(Sink.seq))
      val entities = pids.map(start(_))
      (1 to 12).foreach(n => entities.foreach(persist(_, n)))
      received.foreach(_.futureValue shouldBe (1L to 12L))
    }
  }
}
