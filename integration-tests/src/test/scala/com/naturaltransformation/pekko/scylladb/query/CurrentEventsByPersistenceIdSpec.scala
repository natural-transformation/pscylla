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

import com.naturaltransformation.pekko.scylladb.TestEntity.{DeleteTo, PersistAll, Persisted}
import com.naturaltransformation.pekko.scylladb.query.scaladsl.ScyllaReadJournal
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures}

import org.apache.pekko.actor.ActorRef
import org.apache.pekko.persistence.DeleteMessagesSuccess
import org.apache.pekko.persistence.query.PersistenceQuery
import org.apache.pekko.stream.scaladsl.Sink

object EventsByPersistenceIdSpec {

  /** Small partitions and pages. So a few events are already spread over several of them. */
  val Config: String = """
    pekko.persistence.scylladb {
      journal.target-partition-size = 5
      query.events-by-persistence-id-gap-timeout = 60s
    }
    datastax-java-driver.profiles.pekko-persistence-scylladb-profile.basic.request.page-size = 2
  """
}

class CurrentEventsByPersistenceIdSpec extends ScyllaSpec(EventsByPersistenceIdSpec.Config) with TagFixtures {

  /** Runs the query for many ranges at the same time. */
  private def sequenceNrsIn(pid: String, ranges: Seq[(Long, Long)]): Seq[Seq[Long]] =
    Future
      .traverse(ranges) { case (from, to) =>
        queries.currentEventsByPersistenceId(pid, from, to).map(_.sequenceNr).runWith(Sink.seq)
      }(implicitly, system.dispatcher)
      .futureValue

  private def deleteTo(entity: ActorRef, sequenceNr: Long): Unit = {
    entity ! DeleteTo(sequenceNr)
    expectMsg(DeleteMessagesSuccess(sequenceNr))
  }

  private def withQueriesOf(overrides: String)(test: ScyllaReadJournal => Unit): Unit = {
    val other = anotherNode(overrides)
    try test(PersistenceQuery(other).readJournalFor[ScyllaReadJournal](ScyllaReadJournal.Identifier))
    finally shutdown(other, duration = 30.seconds)
  }

  "A query for the current events of a persistence id" must {

    "deliver any range of its events" in {
      val pid = newPid()
      persist(start(pid), 1 to 23: _*)
      persist(start(newPid()), "of another persistence id")

      val ranges = for {
        from <- List[Long](0, 1, 2, 5, 6, 7, 16, 23, 24, 100)
        to   <- List[Long](0, 1, 4, 5, 6, 20, 22, 23, 24, Long.MaxValue)
      } yield (from, to)
      sequenceNrsIn(pid, ranges) shouldBe ranges.map { case (from, to) =>
        (1L to 23L).filter(nr => nr >= from && nr <= to)
      }
      currentEvents(pid) shouldBe (1 to 23)
    }

    "complete when there are no events" in {
      currentEvents(newPid()) shouldBe empty
    }

    "find the events of all writes, also when a write leaves a partition empty" in {
      val pid    = newPid()
      val entity = start(pid)
      // Both writes of 6 events start in one partition and end in the next one. All events of a write are in the
      // partition of its last event. So the first of them (16 to 21) leaves a partition without any event.
      List(1, 4, 5, 3, 2, 6, 1, 6, 2).foreach { size =>
        entity ! PersistAll((1 to size).toList)
        expectMsg(Persisted)
      }
      partitionsOf(pid) shouldBe Set(0, 1, 2, 4, 5)

      val ranges = (1L to 31L).map(_ -> Long.MaxValue)
      sequenceNrsIn(pid, ranges) shouldBe ranges.map { case (from, _) => from to 30L }
    }

    "tell the same about an event as a query by tag" in {
      val (pid, tag) = (newPid(), newTag())
      persistTagged(start(pid), Set(tag), "1", "2", "3", "4", "5", "6")
      val envelopes = queries.currentEventsByPersistenceId(pid, 0, Long.MaxValue).runWith(Sink.seq).futureValue
      envelopes shouldBe currentEnvelopes(tag) // that is the event, persistence id, sequence number and offset
      envelopes.map(_.timestamp) shouldBe currentEnvelopes(tag).map(_.timestamp)
    }

    "deliver the metadata of events" in {
      val pid = newPid()
      writeMessages(List(newEvent(pid, 1, Set.empty, metadata = Some("some metadata")), newEvent(pid, 2, Set.empty)))
      queries
        .currentEventsByPersistenceId(pid, 0, Long.MaxValue)
        .map(_.eventMetadata)
        .runWith(Sink.seq)
        .futureValue shouldBe List(Some("some metadata"), None)
    }

    "not deliver events that have been deleted" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, 1 to 12: _*)
      deleteTo(entity, 7)
      sequenceNrsIn(pid, List(0L -> Long.MaxValue, 3L -> 9L, 9L -> 10L, 1L -> 7L)) shouldBe
        List(8L to 12L, 8L to 9L, 9L to 10L, Nil)

      deleteTo(entity, 12)
      currentEvents(pid) shouldBe empty
      persist(entity, 13)
      currentEvents(pid) shouldBe List(13)
    }

    "wait for an event that is missing, also when it is the first one of a partition" in {
      val pid    = newPid()
      val events = newEvents(pid, 1L to 12L)(_ => Set.empty)
      // The last one of a partition, the first one of a partition, and one in the middle.
      val missing = List(5L, 6L, 9L)
      events.filterNot(event => missing.contains(event.sequenceNr)).foreach(event => writeMessages(List(event)))

      withProbe(queries.currentEventsByPersistenceId(pid, 0, Long.MaxValue).map(_.sequenceNr)) { probe =>
        probe.request(100).expectNextN(1L to 4L).expectNoMessage(200.millis)
        writeMessages(List(events(4)))
        probe.expectNext(5L).expectNoMessage(200.millis)
        writeMessages(List(events(5)))
        probe.expectNextN(6L to 8L).expectNoMessage(200.millis)
        writeMessages(List(events(8)))
        probe.expectNextN(9L to 12L).expectComplete()
      }
    }

    "fail when an event stays missing" in {
      val pid = newPid()
      newEvents(pid, List(1, 2, 4))(_ => Set.empty).foreach(event => writeMessages(List(event)))
      withQueriesOf("pekko.persistence.scylladb.query.events-by-persistence-id-gap-timeout = 1s") { journal =>
        withProbe(journal.currentEventsByPersistenceId(pid, 0, Long.MaxValue).map(_.sequenceNr)) { probe =>
          probe.request(100).expectNext(1L, 2L)
          probe.expectError().getMessage should include("Sequence number [3] still missing")
        }
      }
    }

    "skip missing events and partitions when that is allowed" in {
      val pid         = newPid()
      val sequenceNrs = List(2L, 3L, 9L, 21L, 22L, 40L)
      newEvents(pid, sequenceNrs)(_ => Set.empty).foreach(event => writeMessages(List(event)))
      withQueriesOf("pekko.persistence.scylladb.query.gap-free-sequence-numbers = off") { journal =>
        journal
          .currentEventsByPersistenceId(pid, 0, Long.MaxValue)
          .map(_.sequenceNr)
          .runWith(Sink.seq)
          .futureValue shouldBe sequenceNrs
      }
    }
  }

  private def partitionsOf(pid: String): Set[Long] =
    cql(s"SELECT partition_nr FROM $keyspace.messages WHERE persistence_id = ? ALLOW FILTERING", pid)
      .map(_.getLong("partition_nr"))
      .toSet
}
