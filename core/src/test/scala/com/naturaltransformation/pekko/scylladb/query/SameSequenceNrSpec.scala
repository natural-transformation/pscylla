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

import java.util.concurrent.atomic.AtomicBoolean

import scala.concurrent.Await
import scala.concurrent.duration._

import com.datastax.oss.driver.api.core.cql.Row
import com.typesafe.config.ConfigFactory

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.scaladsl.{Sink, Source}
import org.apache.pekko.testkit.TestKit

import org.scalacheck.{Gen, Shrink}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

/**
 * Several events can have the same sequence number, for example when a write arrives long after it has failed. The
 * replay filter of Pekko decides which one is valid. So it must get all of them, also at the end of a query.
 */
class SameSequenceNrSpec
    extends TestKit(ActorSystem("SameSequenceNrSpec"))
    with AnyWordSpecLike
    with Matchers
    with ScalaCheckPropertyChecks
    with BeforeAndAfterAll {

  implicit override val generatorDrivenConfig: PropertyCheckConfiguration =
    PropertyCheckConfiguration(minSuccessful = 500)

  // A smaller example would have gaps, and the stage waits for the missing events. That takes very long.
  private implicit def noShrink[T]: Shrink[T] = Shrink.withLazyList(_ => LazyList.empty)

  override protected def afterAll(): Unit = shutdown(system)

  private val settings = new QuerySettings(
    ConfigFactory
      .parseString("query.events-by-persistence-id-gap-timeout = 1s")
      .withFallback(ConfigFactory.load().getConfig("pekko.persistence.scylladb"))
  )

  private def sequenceNrs(
    messages: EventsReader,
    partitionSize: Long,
    from: Long = 0,
    to: Long = Long.MaxValue,
    max: Long = Long.MaxValue
  ): Seq[Long] = {
    val stage = new EventsByPersistenceIdStage("p", from, to, max, None, messages, partitionSize, settings)
    Await.result(Source.fromGraph(stage).map(_.getLong("sequence_nr")).runWith(Sink.seq), 10.seconds)
  }

  /** Cuts rows into pages at random places. Pages can be empty. */
  private val cuts: Gen[Seq[Row] => List[Seq[Row]]] =
    Gen.listOf(Gen.choose(0, 4)).map { sizes => (rows: Seq[Row]) =>
      val (pages, rest) = sizes.foldLeft((List.empty[Seq[Row]], rows)) { case ((done, left), size) =>
        (done :+ left.take(size), left.drop(size))
      }
      pages :+ rest
    }

  "Events with the same sequence number" must {

    "all be emitted, wherever the query ends" in {
      val layouts = for {
        partitionSize <- Gen.choose(1, 6)
        writes        <- Gen.listOf(Gen.choose(1, partitionSize))
        // how often each event is there
        copies <- Gen.listOfN(writes.sum, Gen.frequency(3 -> 1, 1 -> 2, 1 -> 3))
      } yield (
        partitionSize,
        FakeMessages.written(writes, partitionSize).zip(copies).flatMap { case (event, times) =>
          List.fill(times)(event)
        }
      )

      forAll(layouts, cuts, Gen.choose(0L, 10L), Gen.choose(0L, 30L), Gen.choose(0, 20)) {
        case ((partitionSize, stored), cut, from, to, max) =>
          val inRange = stored.map(_.sequenceNr).filter(nr => nr >= from && nr <= to)
          val wanted  = inRange.distinct.take(max).toSet

          sequenceNrs(new FakeMessages(stored, cut = cut), partitionSize, from, to, max) shouldBe inRange.filter(wanted)
      }
    }

    "not push the last event out of a batch of the replay" in {
      // Pekko asks for the events of 10 sequence numbers, and for at most 10 events.
      val messages = new FakeMessages(List(1, 2, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11).map(FakeEvent(_, 0)))
      sequenceNrs(messages, partitionSize = 100, from = 1, to = 10, max = 10) should contain(10L)
    }

    "all be emitted when they have been missing at first" in {
      val firstQuery = new AtomicBoolean(true)
      val messages   = new FakeMessages(
        List(1, 2, 2, 3).map(FakeEvent(_, 0)),
        cut = rows => List(if (firstQuery.getAndSet(false)) rows.filter(_.getLong("sequence_nr") != 2) else rows)
      )
      sequenceNrs(messages, partitionSize = 10) shouldBe List(1, 2, 2, 3)
    }
  }
}
