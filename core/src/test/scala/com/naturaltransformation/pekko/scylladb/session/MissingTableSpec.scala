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

package com.naturaltransformation.pekko.scylladb.session

import java.util.concurrent.{CompletionException, TimeoutException}

import com.datastax.oss.driver.api.core.servererrors.InvalidQueryException

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

/** The cleanup tool ignores this failure. So it must not be mixed up with others, or else rows are left behind silently. */
class MissingTableSpec extends AnyWordSpec with Matchers {

  private def isMissingTable(failure: Throwable): Boolean =
    failure match {
      case MissingTable() => true
      case _              => false
    }

  private def refused(message: String) = new InvalidQueryException(null, message)

  "MissingTable" must {

    "match the answer of ScyllaDB, also when the driver has wrapped it" in {
      val failure = refused("unconfigured table tag_write_progress")
      isMissingTable(failure) shouldBe true
      isMissingTable(new CompletionException(failure)) shouldBe true
      isMissingTable(new CompletionException(new CompletionException(failure))) shouldBe true
    }

    "not match any other failure" in {
      isMissingTable(refused("Key may not be empty")) shouldBe false
      isMissingTable(new CompletionException(refused("Keyspace unknown does not exist"))) shouldBe false
      isMissingTable(new TimeoutException("unconfigured table")) shouldBe false
      isMissingTable(new CompletionException(new TimeoutException)) shouldBe false
      isMissingTable(new CompletionException("without a cause", null)) shouldBe false
    }
  }
}
