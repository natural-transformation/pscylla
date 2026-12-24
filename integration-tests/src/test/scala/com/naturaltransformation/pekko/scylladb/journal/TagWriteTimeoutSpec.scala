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

import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures}

/** The tag writers wait for more events here, which is like a slow database. */
class TagWriteTimeoutSpec
    extends ScyllaSpec("""
      pekko.persistence.scylladb.events-by-tag {
        flush-interval = 11s
        tag-write-timeout = 28s
      }
    """)
    with TagFixtures {

  "A tag write" must {
    "take more than ten seconds when tag-write-timeout allows it" in {
      val (pid, tag) = (newPid(), newTag())
      // The actor would stop after a timeout. Then there is no answer.
      persistTagged(start(pid), Set(tag), "1")
      tagNumbers(tag, pid) shouldBe numbered(List(1))
    }
  }
}
