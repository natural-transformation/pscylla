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

import scala.concurrent.Await
import scala.concurrent.duration._

import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pekko.scylladb.PropertyChecks
import com.naturaltransformation.pekko.scylladb.journal.FakeJournalTables

import org.apache.pekko.NotUsed
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.scaladsl.{Sink, Source}
import org.apache.pekko.stream.testkit.scaladsl.TestSink
import org.apache.pekko.testkit.TestKit

import org.scalacheck.{Gen, Shrink}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

class EventsByPersistenceIdStageSpec
    extends TestKit(ActorSystem("EventsByPersistenceIdStageSpec"))
    with AnyWordSpecLike
    with Matchers
    with PropertyChecks
    with BeforeAndAfterAll {

  implicit override val generatorDrivenConfig: PropertyCheckConfiguration =
    PropertyCheckConfiguration(minSuccessful = 500)

  // A smaller example would not be possible in a real journal.
  private implicit def noShrink[T]: Shrink[T] = Shrink.shrinkAny

  override protected def afterAll(): Unit = shutdown(system)

  private def settings(overrides: String = ""): QuerySettings =
    new QuerySettings(
      ConfigFactory
        .parseString(overrides)
        .withFallback(ConfigFactory.parseString("query.events-by-persistence-id-gap-timeout = 1s"))
        .withFallback(ConfigFactory.load().getConfig("pekko.persistence.scylladb"))
    )

  private def events(
    messages: EventsReader,
    partitionSize: Long,
    from: Long = 0,
    to: Long = Long.MaxValue,
    max: Long = Long.MaxValue,
    refreshInterval: Option[FiniteDuration] = None,
    overrides: String = ""
  ): Source[Long, NotUsed] =
    Source
      .fromGraph(
        new EventsByPersistenceIdStage(
          "p",
          from,
          to,
          max,
          refreshInterval,
          messages,
          partitionSize,
          settings(overrides)
        )
      )
      .map(_.getLong("sequence_nr"))

  private def all(source: Source[Long, NotUsed]): Seq[Long] = Await.result(source.runWith(Sink.seq), 10.seconds)

  /** Partition size and events. A write can be larger than a partition, and then it leaves the one before it empty. */
  private val journals: Gen[(Int, Vector[FakeEvent])] = for {
    partitionSize <- Gen.choose(1, 6)
    writes        <- Gen.listOf(Gen.choose(1, 2 * partitionSize))
  } yield {
    val partitions = FakeJournalTables.partitionsOf(writes, partitionSize)
    (partitionSize, partitions.zipWithIndex.map { case (partition, n) => FakeEvent(n + 1L, partition) })
  }

  "A query for current events" must {

    "emit every event once and in order, for any layout of partitions and pages" in {
      forAll(
        journals,
        RandomPages.cuts,
        Gen.choose(0L, 20L),
        Gen.choose(0L, 40L),
        Gen.choose(0L, 20L),
        Gen.choose(0L, 30L)
      ) { case ((partitionSize, stored), cut, from, to, deletedTo, max) =>
        val deleted  = math.min(deletedTo, stored.size)
        val messages = new FakeMessages(stored.filter(_.sequenceNr > deleted), deleted, cut)
        val expected = stored.map(_.sequenceNr).filter(nr => nr > deleted && nr >= from && nr <= to).take(max.toInt)

        all(events(messages, partitionSize, from, to, max)) shouldBe expected
        // At most every partition up to the last one, and the two after it. More means that it asks the same again.
        messages.queries should be <= (stored.lastOption.fold(0)(_.partition.toInt + 1) + 3)
      }
    }

    "complete when the next partition has only empty pages" in {
      // This is what ScyllaDB returns when a partition is full of tombstones.
      val messages = new FakeMessages(
        List(FakeEvent(1, 0), FakeEvent(2, 0)),
        cut = rows => if (rows.isEmpty) List(Nil, Nil, Nil) else List(rows)
      )
      all(events(messages, partitionSize = 2)) shouldBe List(1, 2)
      messages.queries should be <= 4
    }

    "fail when an event stays missing" in {
      val messages = new FakeMessages(List(FakeEvent(1, 0), FakeEvent(3, 0)))
      val failure  = intercept[IllegalStateException](all(events(messages, partitionSize = 10)))
      failure.getMessage should include("Sequence number [2] still missing")
      failure.getMessage should include("saw unexpected seqNr [3]")
    }

    "find an event that arrives late, also when it is the first one of a partition" in {
      val messages = new FakeMessages(List(FakeEvent(1, 0), FakeEvent(2, 0), FakeEvent(4, 1)))
      val probe    = events(messages, partitionSize = 2).runWith(TestSink[Long]())
      probe.request(10).expectNext(1L, 2L)
      probe.expectNoMessage(100.millis)
      messages.add(FakeEvent(3, 1))
      probe.expectNext(3L, 4L).expectComplete()
    }

    "emit events that have the same sequence number, because the replay filter handles them" in {
      val messages = new FakeMessages(List(FakeEvent(1, 0), FakeEvent(2, 0), FakeEvent(2, 0), FakeEvent(3, 0)))
      all(events(messages, partitionSize = 10)) shouldBe List(1, 2, 2, 3)
    }

    "skip gaps and missing partitions when that is allowed" in {
      val messages  = new FakeMessages(List(FakeEvent(1, 0), FakeEvent(3, 0), FakeEvent(21, 4), FakeEvent(25, 4)))
      val allowGaps = "query.gap-free-sequence-numbers = off"
      all(events(messages, partitionSize = 5, overrides = allowGaps)) shouldBe List(1, 3, 21, 25)
    }
  }

  "A live query" must {

    "emit events that are written later, in the same partition and in later ones" in {
      val messages = new FakeMessages(List(FakeEvent(1, 0)))
      val probe    = events(messages, partitionSize = 2, refreshInterval = Some(20.millis)).runWith(TestSink[Long]())
      probe.request(10).expectNext(1L)
      messages.add(FakeEvent(2, 0))
      probe.expectNext(2L)
      // a write of two events that starts in partition 1 and ends in partition 2 leaves partition 1 empty
      messages.add(FakeEvent(3, 2)); messages.add(FakeEvent(4, 2)); messages.add(FakeEvent(5, 2))
      probe.expectNext(3L, 4L, 5L)
      probe.cancel()
    }

    "not complete at the end of the events, also when gaps are allowed" in {
      val messages = new FakeMessages(List(FakeEvent(1, 0)))
      val probe    = events(
        messages,
        partitionSize = 2,
        refreshInterval = Some(20.millis),
        overrides = "query.gap-free-sequence-numbers = off"
      ).runWith(TestSink[Long]())
      probe.request(10).expectNext(1L)
      probe.expectNoMessage(200.millis)
      messages.add(FakeEvent(2, 0))
      probe.expectNext(2L)
      probe.cancel()
    }

    "fail when an event stays missing" in {
      val messages = new FakeMessages(List(FakeEvent(1, 0), FakeEvent(3, 0)))
      val probe    = events(messages, partitionSize = 10, refreshInterval = Some(20.millis)).runWith(TestSink[Long]())
      probe.request(10).expectNext(1L)
      probe.expectError().getMessage should include("Sequence number [2] still missing")
    }

    "complete when it has reached the last sequence number that is wanted" in {
      val messages = new FakeMessages(List(FakeEvent(1, 0)))
      val probe    =
        events(messages, partitionSize = 2, to = 2, refreshInterval = Some(20.millis)).runWith(TestSink[Long]())
      probe.request(10).expectNext(1L)
      messages.add(FakeEvent(2, 0))
      probe.expectNext(2L).expectComplete()
    }
  }
}
