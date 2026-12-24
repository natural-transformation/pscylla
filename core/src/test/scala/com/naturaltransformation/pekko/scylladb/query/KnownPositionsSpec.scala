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

import com.datastax.oss.driver.api.core.uuid.Uuids

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class KnownPositionsSpec extends AnyWordSpec with Matchers {

  private val start = 1700000000000L

  private def at(number: Long): TagPosition = TagPosition(number, Uuids.startOf(start + number))

  "Known positions" must {

    "be the last ones that have been seen" in {
      val known = KnownPositions(Map("p" -> at(3), "q" -> at(1)), now = 0)
        .updated("p", at(4), now = 0)
        .updated(Map("q" -> at(2), "r" -> at(7)), now = 0)
      List("p", "q", "r", "s").map(known.get) shouldBe List(Some(at(4)), Some(at(2)), Some(at(7)), None)
    }

    "tell which positions have not been seen" in {
      val known = KnownPositions(Map("ahead" -> at(5), "same" -> at(3), "behind" -> at(2)), now = 0)
      val found = Map("ahead" -> at(3), "same" -> at(3), "behind" -> at(3), "unknown" -> at(1))
      known.notSeen(found) shouldBe Map("behind" -> at(3), "unknown" -> at(1))
    }

    "only be forgotten when they are too old" in {
      val known = KnownPositions(Map("p" -> at(1), "q" -> at(1), "r" -> at(1)), now = 1000)
        .updated("q", at(2), now = 1500)
        .updated(Map("r" -> at(2)), now = 2000)

      def remaining(now: Long) = known.withoutOlderThan(1.second, now, query = start + 10000).entries.keySet
      remaining(now = 2000) shouldBe Set("p", "q", "r")
      remaining(now = 2001) shouldBe Set("q", "r")
      remaining(now = 3000) shouldBe Set("r")
      remaining(now = 3001) shouldBe empty
    }

    // A query that is behind can find these events again.
    "not be forgotten when their events are not old for the query" in {
      val known = KnownPositions(Map("p" -> at(1), "q" -> at(2)), now = 0)

      def remaining(query: Long) = known.withoutOlderThan(1.second, now = 10000, query).entries.keySet
      remaining(query = start + 2) shouldBe Set("p", "q")
      remaining(query = start + 1002) shouldBe Set("q")
      remaining(query = start + 1003) shouldBe empty
    }

    "remember that some have been forgotten" in {
      val known                                         = KnownPositions(Map("p" -> at(1)), now = 1000)
      def cleanUp(positions: KnownPositions, now: Long) =
        positions.withoutOlderThan(1.second, now, query = start + 10000)
      cleanUp(known, now = 2000).anyForgotten shouldBe false
      val later = cleanUp(known, now = 2001)
      later.anyForgotten shouldBe true
      cleanUp(later.updated("p", at(2), now = 2001), now = 2001).anyForgotten shouldBe true
    }
  }
}
