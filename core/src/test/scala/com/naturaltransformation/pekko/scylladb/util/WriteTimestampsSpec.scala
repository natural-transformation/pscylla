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

package com.naturaltransformation.pekko.scylladb.util

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class WriteTimestampsSpec extends AnyWordSpec with Matchers {

  "Timestamps of writes" must {

    "be the time in microseconds, like those of the driver" in {
      val before = System.currentTimeMillis()
      val time   = new WriteTimestamps().next()
      val after  = System.currentTimeMillis()
      time should (be >= before * 1000 and be <= after * 1000)
    }

    "always become higher, also when the clock stands still or goes back" in {
      val clock      = Iterator(1000L, 1000L, 1000L, 998L, 1001L)
      val timestamps = new WriteTimestamps(() => clock.next())
      List.fill(5)(timestamps.next()) shouldBe List(1000000L, 1000001L, 1000002L, 1000003L, 1001000L)
    }
  }
}
