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

package com.naturaltransformation.pscylla.query

import scala.concurrent.duration._
import scala.concurrent.{Await, Future}
import scala.util.Random

import com.datastax.oss.driver.api.core.cql.Row
import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pscylla.util.TimeUuids

import org.apache.pekko.NotUsed
import org.apache.pekko.pattern
import org.apache.pekko.stream.scaladsl.{Sink, Source}

/**
 * Runs many queries at the same time while events arrive in a random order. The pages, the clocks of the nodes and the
 * speed of downstream are random too.
 *
 * @param writtenInOrder whether the events of one persistence id arrive in the order of their numbers
 */
abstract class EventsByTagRandomDelays(name: String, scanForNewPersistenceIds: String, writtenInOrder: Boolean)
    extends EventsByTagFixture(name)
    with SameDayForWholeTest {
  import system.dispatcher

  // An event can have a lower offset than the one before it, but not by more than this (in milliseconds).
  private val clockDifference = 50

  private val overrides = s"""
    query.refresh-interval = 10ms
    events-by-tag {
      back-track.interval = 10ms
      new-persistence-id-scan-timeout = $scanForNewPersistenceIds
      eventual-consistency-delay = ${clockDifference}ms
    }
  """

  // The gap at midnight can move a timestamp across the next boundary.
  // Test each boundary against the time after the preceding adjustments.
  protected def leaveSpace(time: Long, midnight: Long, offset: Long): Long = {
    val afterMidnight = if (time >= midnight) time + 200 else time
    if (afterMidnight >= offset - 100) afterMidnight + 200 else afterMidnight
  }

  /** The events of up to five persistence ids. Some are visible when the query starts, and others arrive later. */
  private class Scenario {
    private val end = currentTime() - 1000

    /** A query can start here. */
    val offset: Long = end - 30000

    // Offsets are not in the wrong order around these times. That would not work at midnight, because missing events are
    // not looked for in the next time bucket. And a query never sees events before the offset where it starts.
    private val midnight = bucketsAgo(0)

    val events: Seq[FakeTaggedEvent] =
      for {
        pid <- 1 to 1 + Random.nextInt(5)
        // the time between two events is often shorter than the difference of the clocks
        gaps            = List.fill(1 + Random.nextInt(8))(Random.nextInt(if (Random.nextBoolean()) 20 else 10000))
        first           = (if (Random.nextInt(3) == 0) bucketsAgo(0) - 5000 else offset - 20000) + Random.nextInt(1000)
        times           = gaps.scanLeft(first)(_ + _).map(leaveSpace(_, midnight, offset))
        (time, number) <- times.filter(_ < end).zip(LazyList.from(1))
      } yield event(s"p$pid", number, time - Random.nextInt(clockDifference), counter = pid)

    private val arrivals: Seq[FakeTaggedEvent] = {
      val shuffled = Random.shuffle(events)
      val ordered  = events.groupBy(_.persistenceId).view.mapValues(_.sortBy(_.number).iterator).toMap
      if (writtenInOrder) shuffled.map(event => ordered(event.persistenceId).next()) else shuffled
    }

    private val (early, late) = arrivals.splitAt(Random.nextInt(events.size + 1))

    val visible: Seq[Event] = early.map(event => event.persistenceId -> event.number)

    val views = new FakeTagViews(bucketSize, cut)

    private def cut(rows: Seq[Row]): List[Seq[Row]] =
      if (rows.isEmpty) List.fill(1 + Random.nextInt(3))(Nil)
      else {
        val (page, rest) = rows.splitAt(Random.nextInt(5))
        page :: cut(rest)
      }

    private def slowly[T](value: => T): Future[T] =
      pattern.after(Random.nextInt(15).millis, system.scheduler)(Future(value))

    /** Runs the query, and adds the late events one by one. */
    def run(query: Source[Event, NotUsed]): Future[Seq[Event]] = {
      views.add(early: _*)
      val result = query.mapAsync(1)(event => slowly(event)).runWith(Sink.seq)
      late.foldLeft(Future.unit)((previous, event) => previous.flatMap(_ => slowly(views.add(event))))
      result
    }
  }

  private def forManyScenarios(query: Scenario => Source[Event, NotUsed])(check: (Scenario, Seq[Event]) => Unit): Unit =
    List.fill(100)(new Scenario).map(scenario => scenario -> scenario.run(query(scenario))).foreach {
      case (scenario, result) =>
        withClue(s"${scenario.events.sortBy(_.offset)(TimeUuids.ordering)}, visible ${scenario.visible}: ") {
          check(scenario, Await.result(result, 90.seconds))
        }
    }

  private def numbersOf(events: Seq[Event]): Map[String, Seq[Long]] = events.groupMap(_._1)(_._2)

  private def expected(events: Seq[FakeTaggedEvent]): Map[String, Seq[Long]] =
    events.groupMap(_.persistenceId)(_.number)

  "A live query" must {

    "deliver every event once and in order, although events arrive late" in {
      forManyScenarios(s => live(s.views, overrides = overrides).take(s.events.size)) { (scenario, delivered) =>
        numbersOf(delivered) shouldBe expected(scenario.events)
      }
    }

    "do that from an offset, for persistence ids whose first number has been looked up" in {
      def wanted(scenario: Scenario) =
        scenario.events.filter(event => Uuids.unixTimestamp(event.offset) >= scenario.offset)

      forManyScenarios { scenario =>
        val offset = Uuids.startOf(scenario.offset)
        val known  = expected(wanted(scenario)).map { case (pid, numbers) =>
          pid -> TagPosition(numbers.min - 1, offset)
        }
        live(scenario.views, from = Some(offset), known, overrides).take(wanted(scenario).size)
      } { (scenario, delivered) =>
        numbersOf(delivered) shouldBe expected(wanted(scenario))
      }
    }
  }

  "A query for current events" must {

    "deliver all events that are visible when it starts, and none twice or in the wrong order" in {
      forManyScenarios(s => current(s.views, overrides = overrides)) { (scenario, delivered) =>
        numbersOf(delivered).foreach { case (pid, numbers) => withClue(pid)(numbers shouldBe (1 to numbers.size)) }
        delivered should contain allElementsOf scenario.visible
      }
    }
  }
}

class EventsByTagRandomDelaysSpec
    extends EventsByTagRandomDelays(
      "EventsByTagRandomDelaysSpec",
      scanForNewPersistenceIds = "60s",
      writtenInOrder = false
    ) {
  "The timestamp generator" must {
    "keep the query offset clear of clock skew after moving events away from midnight" in {
      val offset = 30000L
      // Adding the midnight gap alone would put this just 20 ms after the offset.
      // Moving the clock back 30 ms could then put the next event before the offset.
      leaveSpace(offset - 180, midnight = 0L, offset = offset) - 30 should be > offset
    }
  }
}

/**
 * With the default, a query looks for the first event of a persistence id only once. That is enough, because a tag writer
 * writes the events of a persistence id in their order. So number 1 is there when the query sees number 2.
 */
class EventsByTagDefaultScanSpec
    extends EventsByTagRandomDelays(
      "EventsByTagDefaultScanSpec",
      scanForNewPersistenceIds = "0s",
      writtenInOrder = true
    )
