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

import com.naturaltransformation.pekko.scylladb.PropertyChecks
import com.naturaltransformation.pekko.scylladb.journal.FakeTagStorage.{event, eventAt}

import org.scalacheck.Gen
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class TagNumbersSpec extends AnyWordSpec with Matchers with PropertyChecks {

  private val pid = "p1"

  /** The numbers that the events get, or None if they are refused. */
  private def assign(numbers: TagNumbers, sequenceNrs: Long*): Option[(TagNumbers, Seq[Long])] =
    numbers.assign(sequenceNrs.map(event(pid, _))).map { case (after, numbered) => after -> numbered.map(_.number) }

  "The numbers of events within a tag" must {

    "start with 1, and have no gaps" in {
      val (after, first) = assign(TagNumbers(), 3, 7).get
      first shouldBe List(1, 2)
      assign(after, 8, 12, 13).get._2 shouldBe List(3, 4, 5)
      after.assign(List(event("p2", 1))).get._2.map(_.number) shouldBe List(1)
    }

    "go on after the progress that has been saved" in {
      assign(TagNumbers().reset(TagProgress(pid, 20, 6)), 21).get._2 shouldBe List(7)
    }

    // Two persistent actors with the same persistence id are running.
    "not be given to events that don't come after the last one" in {
      val numbers = TagNumbers().reset(TagProgress(pid, 20, 6))
      assign(numbers, 20) shouldBe None
      assign(numbers, 19, 21) shouldBe None
      assign(numbers, 22, 21) shouldBe None
      assign(numbers, 21, 21) shouldBe None
    }

    "only be kept for persistence ids that use the tag" in {
      val used = TagNumbers().reset(TagProgress("p2", 0, 0)).reset(TagProgress(pid, 20, 6))
      used.last.keySet shouldBe Set(pid)
      used.isEmpty shouldBe false
      used.reset(TagProgress(pid, 0, 0)).isEmpty shouldBe true
      used.remove(pid).isEmpty shouldBe true
    }
  }

  "The timestamps of the progress" must {

    // Each number is the difference of the clock when an event was written. The persistence id moves between nodes.
    val differences = Gen.nonEmptyListOf(Gen.oneOf(Gen.const(0), Gen.choose(-5000, 5000)))

    def eventsOf(differences: List[Int]): List[Serialized] =
      differences.zipWithIndex.map { case (difference, i) =>
        eventAt(1700000000000L + i * 20 + difference, pid, i + 1L)
      }

    "increase, also when the clocks are different" in {
      forAll(differences) { differences =>
        val timestamps = TagNumbers().assign(eventsOf(differences)).get._2.map(_.written)
        timestamps shouldBe timestamps.distinct.sorted
      }
    }

    "be the same on every node, wherever it starts and in how many parts it writes the events" in {
      forAll(differences, Gen.choose(0, 100), Gen.choose(1, 10)) { (differences, start, size) =>
        val all           = TagNumbers().assign(eventsOf(differences)).get._2
        val (saved, rest) = all.splitAt(start % all.size)
        val first         = saved.lastOption.fold(TagNumbers()) { last =>
          TagNumbers().reset(TagProgress(pid, last.event.sequenceNr, last.number, last.written))
        }
        val (_, again) =
          rest.map(_.event).grouped(size).foldLeft((first, List.empty[NumberedEvent])) { case ((numbers, done), part) =>
            val (after, numbered) = numbers.assign(part).get
            (after, done ++ numbered)
          }
        again shouldBe rest
      }
    }

    "be the time of the event, unless the last progress has a later one" in {
      val time                      = 1700000000000L
      def next(written: Long): Long =
        TagNumbers().reset(TagProgress(pid, 20, 6, written)).assign(List(eventAt(time, pid, 21))).get._2.head.written
      next(written = (time - 1) * 1000) shouldBe time * 1000
      next(written = time * 1000) shouldBe time * 1000 + 1
      // For example a row of Pekko Persistence Cassandra, from a node with a clock that was ahead
      next(written = (time + 4000) * 1000) shouldBe (time + 4000) * 1000 + 1
    }

    "come after the first row of a tag, which has number 0" in {
      val time       = 1700000000000L
      val numbers    = TagNumbers().reset(TagProgress(pid, 0, 0, written = (time + 4000) * 1000))
      val (_, first) = numbers.assign(List(eventAt(time, pid, 21))).get
      first.map(e => e.number -> e.written) shouldBe List(1L -> ((time + 4000) * 1000 + 1))
    }
  }
}
