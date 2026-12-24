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

import com.naturaltransformation.pekko.scylladb.journal.FakeTagStorage.event

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class TagNumbersSpec extends AnyWordSpec with Matchers {

  private val pid = "p1"

  /** The numbers that the events get, or None if they are refused. */
  private def assign(numbers: TagNumbers, sequenceNrs: Long*): Option[(TagNumbers, Seq[Long])] =
    numbers.assign(sequenceNrs.map(event(pid, _))).map { case (after, numbered) => after -> numbered.map(_._2) }

  "The numbers of events within a tag" must {

    "start with 1, and have no gaps" in {
      val (after, first) = assign(TagNumbers(), 3, 7).get
      first shouldBe List(1, 2)
      assign(after, 8, 12, 13).get._2 shouldBe List(3, 4, 5)
      after.assign(List(event("p2", 1))).get._2.map(_._2) shouldBe List(1)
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
}
