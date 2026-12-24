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

import java.util.UUID

import scala.concurrent.duration._

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.journal.TimeBucket
import com.naturaltransformation.pekko.scylladb.query.MissingEventsSearch.{Failed, Finished}
import com.naturaltransformation.pekko.scylladb.util.TimeUuids
import com.naturaltransformation.pekko.scylladb.{Minute, PersistenceId}

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class MissingEventsSearchSpec extends AnyWordSpec with Matchers {

  private val minute = Minute.durationMillis
  private val start  = 1700000000000L / minute * minute

  /** An offset, in seconds after the start of a time bucket. */
  private def at(seconds: Double): UUID = Uuids.startOf(start + (seconds * 1000).toLong)

  private def event(pid: PersistenceId, number: Long, seconds: Double): TagViewRow =
    TagViewRow(pid, sequenceNr = number * 10, at(seconds), number, row = null)

  private def bucket(minutes: Int): TimeBucket = TimeBucket(start + minutes * minute, Minute)

  private def later: Deadline   = Deadline.now + 1.hour
  private def overdue: Deadline = Deadline.now - 1.second

  private def before(
    event: TagViewRow,
    lastKnown: Option[Long],
    from: UUID = at(0),
    requiredDeadline: Deadline = later,
    optionalDeadline: Deadline = later
  ): MissingEventsSearch =
    MissingEventsSearch.before(event, lastKnown, from, event.offset, Minute, requiredDeadline, optionalDeadline)

  private def delayed(
    last: Map[PersistenceId, TagPosition],
    known: Map[PersistenceId, TagPosition] = Map.empty,
    allMustExist: Boolean = true,
    waiting: List[TagViewRow] = Nil,
    from: UUID = at(0),
    query: UUID = at(50),
    requiredDeadline: Deadline = later,
    optionalDeadline: Deadline = later
  ): MissingEventsSearch =
    MissingEventsSearch.delayed(
      last,
      known,
      allMustExist,
      waiting,
      from,
      to = last.values.map(_.offset).max(TimeUuids.ordering),
      query,
      Minute,
      requiredDeadline,
      optionalDeadline
    )

  private def numbersOf(events: List[TagViewRow]): List[(PersistenceId, Long)] =
    events.map(event => event.persistenceId -> event.tagPidSequenceNr)

  "A search before an event" must {

    "look for all numbers between the last known one and the event" in {
      val search = before(event("p", 6, seconds = 30), lastKnown = Some(2))
      search.required shouldBe Map("p" -> Set(3L, 4L, 5L))
      search.optional shouldBe empty
      search.isComplete shouldBe false
      search.outcome shouldBe None
    }

    "only look for events that may exist when nothing is known about the persistence id" in {
      val search = before(event("p", 3, seconds = 30), lastKnown = None)
      search.required shouldBe empty
      search.optional shouldBe Map("p" -> 3L)
      search.isComplete shouldBe false
      search.outcome shouldBe None
    }

    "be complete when all have been found, and deliver the event after them" in {
      val search = before(event("p", 4, seconds = 30), lastKnown = Some(1))
        .lookAt(event("p", 3, seconds = 20))
        .lookAt(event("p", 2, seconds = 10))
      search.isComplete shouldBe true
      search.outcome shouldBe Some(Finished)
      numbersOf(search.result) shouldBe List("p" -> 2, "p" -> 3, "p" -> 4)
      // the query goes on after the event
      search.continueFrom shouldBe at(30)
      search.positions shouldBe Map("p" -> TagPosition(4, at(30)))
    }

    "ignore all other events" in {
      val search = before(event("p", 4, seconds = 30), lastKnown = Some(2))
      val others = List(event("p", 2, seconds = 5), event("p", 5, seconds = 25), event("q", 3, seconds = 20))
      others.foldLeft(search)(_ lookAt _) shouldBe search
    }

    "not deliver an event twice when it is found again" in {
      val found = event("p", 3, seconds = 20)
      List(Some(1L), None).foreach { lastKnown =>
        numbersOf(before(event("p", 4, seconds = 30), lastKnown).lookAt(found).lookAt(found).result) shouldBe
          List("p" -> 3, "p" -> 4)
      }
    }
  }

  "The time buckets of a search" must {

    "be that of the event, and then the one before" in {
      val search = before(event("p", 3, seconds = 150), Some(1), from = at(10))
      search.bucket shouldBe bucket(2)
      val previous = search.previousBucket.get
      previous.bucket shouldBe bucket(1)
      previous.copy(bucket = search.bucket) shouldBe search
      // not further back, although the search starts in an earlier bucket
      previous.previousBucket shouldBe None
    }

    "not include the previous one when the search starts after it" in {
      before(event("p", 3, seconds = 150), Some(1), from = at(120)).previousBucket shouldBe None
      before(event("p", 3, seconds = 150), Some(1), from = at(119)).previousBucket should not be empty
    }

    "be searched again, starting with that of the event" in {
      val search = before(event("p", 3, seconds = 150), Some(1), from = at(10))
      val again  = search.previousBucket.get.afterBothBuckets
      again shouldBe search
      again.previousBucket should not be empty
    }
  }

  "Events that may exist" must {
    // the query has started at an offset, and sees number 6 first
    val search = before(event("p", 6, seconds = 30), lastKnown = None)

    "be required when an event before them has been found" in {
      val next = search.lookAt(event("p", 3, seconds = 20))
      next.required shouldBe Map("p" -> Set(4L, 5L))
      next.optional shouldBe Map("p" -> 3L)

      val last = next.lookAt(event("p", 1, seconds = 10))
      last.required shouldBe Map("p" -> Set(2L, 4L, 5L))
      last.optional shouldBe empty
    }

    "stay optional when only later events have been found" in {
      val next = search.lookAt(event("p", 5, seconds = 20))
      next.required shouldBe empty
      next.optional shouldBe Map("p" -> 5L)
    }

    "stay optional for other persistence ids" in {
      val last = Map("p" -> TagPosition(4, at(30)), "q" -> TagPosition(3, at(40)))
      val next = delayed(last, allMustExist = false).lookAt(event("p", 2, seconds = 10))
      next.required shouldBe Map("p" -> Set(3L, 4L), "q" -> Set(3L))
      next.optional shouldBe Map("p" -> 2L, "q" -> 3L)
    }

    "tell how many events are missing when an earlier one exists" in {
      search.missingAfter(event("p", 1, seconds = 20)) shouldBe 4
      search.missingAfter(event("p", 5, seconds = 20)) shouldBe 0
      search.missingAfter(event("p", 7, seconds = 20)) shouldBe 0
      search.missingAfter(event("q", 1, seconds = 20)) shouldBe 0
    }
  }

  "The outcome of a search" must {

    "be a failure when a required event has not been found in time" in {
      val search = before(event("p", 3, seconds = 30), lastKnown = Some(1), requiredDeadline = overdue)
      search.outcome shouldBe Some(Failed)
      search.lookAt(event("p", 2, seconds = 20)).outcome shouldBe Some(Finished)
    }

    "be fine when an optional event has not been found in time" in {
      val search = before(event("p", 3, seconds = 30), lastKnown = None, optionalDeadline = overdue)
      search.outcome shouldBe Some(Finished)
      numbersOf(search.result) shouldBe List("p" -> 3)
    }

    "depend on the deadline of the required events as long as there are any" in {
      val (required, optional) = (later, overdue)
      val last                 = Map("p" -> TagPosition(3, at(30)))
      val search               =
        delayed(last, allMustExist = false, requiredDeadline = required, optionalDeadline = optional)
      search.outcome shouldBe None
      search.deadline shouldBe required

      val found = search.lookAt(event("p", 3, seconds = 30))
      found.deadline shouldBe optional
      found.outcome shouldBe Some(Finished)
    }

    "depend on that deadline too when events turn out to be required" in {
      val (required, optional) = (later, overdue)
      val search               =
        before(event("p", 4, seconds = 30), lastKnown = None, requiredDeadline = required, optionalDeadline = optional)
      val next = search.lookAt(event("p", 2, seconds = 10))
      next.outcome shouldBe None
      next.deadline shouldBe required
      next.lookAt(event("p", 3, seconds = 20)).outcome shouldBe Some(Finished)
    }
  }

  "A search for delayed events" must {
    val known = Map("p" -> TagPosition(2, at(5)))
    val last  = Map("p" -> TagPosition(4, at(30)), "q" -> TagPosition(2, at(40)))

    "look for all events that the query has not seen" in {
      val search = delayed(last, known)
      search.required shouldBe Map("p" -> Set(3L, 4L), "q" -> Set(1L, 2L))
      search.optional shouldBe empty
      search.positions shouldBe last
    }

    // Events before the offset where the query has started are not found, because the search doesn't look there.
    "not require earlier events of an unknown persistence id when the query has an offset" in {
      val search = delayed(last, known, allMustExist = false)
      search.required shouldBe Map("p" -> Set(3L, 4L), "q" -> Set(2L))
      search.optional shouldBe Map("q" -> 2L)
      // there is nothing before the first event
      delayed(Map("q" -> TagPosition(1, at(40))), allMustExist = false).optional shouldBe empty
    }

    "start in the time bucket of the last event" in {
      val search = delayed(Map("p" -> TagPosition(3, at(30)), "q" -> TagPosition(1, at(70))), known)
      search.bucket shouldBe bucket(1)
      search.previousBucket.map(_.bucket) shouldBe Some(bucket(0))
    }

    "go on where the query was, so that it doesn't skip any events" in {
      delayed(last, known, query = at(35)).continueFrom shouldBe at(35)
    }

    "deliver all events in the order of their offsets, along with those that were waiting" in {
      val search = delayed(last, known, waiting = List(event("r", 1, seconds = 12), event("r", 2, seconds = 35)))
      val found  =
        List(event("q", 2, 40), event("p", 4, 30), event("q", 1, 10), event("p", 3, 20)).foldLeft(search)(_ lookAt _)
      found.outcome shouldBe Some(Finished)
      numbersOf(found.result) shouldBe List("q" -> 1, "r" -> 1, "p" -> 3, "p" -> 4, "r" -> 2, "q" -> 2)
    }

    // The persistent actor has moved to a node with a clock that is behind.
    "deliver the events of a persistence id in the order of their numbers, also when their offsets are swapped" in {
      val search = delayed(Map("p" -> TagPosition(4, at(20)), "q" -> TagPosition(1, at(20.5))), known)
      val found  = List(event("p", 3, 21), event("q", 1, 20.5), event("p", 4, 20)).foldLeft(search)(_ lookAt _)
      numbersOf(found.result) shouldBe List("p" -> 3, "q" -> 1, "p" -> 4)
    }

    // A new query from the offset of number 3 would skip the two others.
    "tell from where a new query can go on, when an event has a higher offset than the next ones" in {
      val search = delayed(Map("p" -> TagPosition(5, at(30)), "q" -> TagPosition(1, at(20.5))), known)
      val found  =
        List(event("p", 3, 21), event("q", 1, 20.5), event("p", 4, 20), event("p", 5, 30)).foldLeft(search)(_ lookAt _)
      numbersOf(found.result) shouldBe List("p" -> 3, "q" -> 1, "p" -> 4, "p" -> 5)
      // Right before the lowest offset that is still to come. None is needed when the offset of the event is fine.
      val before = Some(Uuids.startOf(Uuids.unixTimestamp(at(20)) - 1))
      found.result.map(_.resumeFrom) shouldBe List(before, before, None, None)
    }
  }
}
